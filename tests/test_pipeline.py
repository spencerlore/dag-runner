import shutil
import tempfile
import unittest
from pathlib import Path

from dag_runner import PipelineError, levels, load, only


def write(text):
    d = tempfile.mkdtemp()
    unittest.addModuleCleanup(shutil.rmtree, d, ignore_errors=True)
    path = Path(d, "p.toml")
    path.write_text(text, encoding="utf-8")
    return path


def task(name, needs=(), extra=""):
    return f'[[task]]\nname = "{name}"\ncommand = "echo {name}"\nneeds = {list(needs)!r}\n{extra}\n'.replace("'", '"')


class LoadTests(unittest.TestCase):
    def problems(self, text):
        with self.assertRaises(PipelineError) as caught:
            load(write(text))
        return str(caught.exception).splitlines()

    def test_a_good_file(self):
        tasks, workers = load(write("workers = 2\n" + task("a") + task("b", ["a", "a"], "retries = 1\nretry_wait = 0.5\ntimeout = 3")))
        self.assertEqual(workers, 2)
        self.assertEqual((tasks[1].needs, tasks[1].retries, tasks[1].retry_wait, tasks[1].timeout), (("a",), 1, 0.5, 3))
        self.assertEqual(load(write(task("a")))[1], 4)

    def test_unknown_need_and_duplicates(self):
        self.assertEqual(self.problems(task("a") + task("a") + task("b", ["c"])),
                         ["there are 2 tasks called a", "b needs c, and there is no task called that"])

    def test_a_cycle_is_printed_as_a_path(self):
        self.assertEqual(self.problems(task("a", ["c"]) + task("b", ["a"]) + task("c", ["b"]) + task("d", ["a"])),
                         ["these tasks need each other in a circle: a -> c -> b -> a"])
        self.assertEqual(self.problems(task("a", ["a"])), ["these tasks need each other in a circle: a -> a"])

    def test_a_long_chain_is_fine(self):
        text = task("t0") + "".join(task(f"t{i}", [f"t{i - 1}"]) for i in range(1, 3000))
        self.assertEqual(len(load(write(text))[0]), 3000)

    def test_settings_are_checked(self):
        self.assertEqual(self.problems("worker = 2\nworkers = 0\n" + task("a", (), "retries = -1\nretry = 1\ntimeout = 0") + '[[task]]\nname = "b c"\n'),
                         ["there is no setting called worker", "workers should be a whole number, 1 or more",
                          "a: retries should be a whole number, 0 or more", "a has a setting called retry, which means nothing",
                          "a: timeout should be a number of seconds above 0", "b c has no command", "b c: name should be made of letters, digits, _ . and -"])

    def test_not_toml_or_no_tasks(self):
        self.assertIn("is not valid TOML", self.problems("[[task]\n")[0])
        self.assertEqual(self.problems("workers = 1\n"), ["there are no tasks. Each one starts with [[task]]"])
        with self.assertRaises(PipelineError) as caught:
            load(Path(tempfile.gettempdir(), "there-is-no-such-pipeline.toml"))
        self.assertIn("cannot read", str(caught.exception))

    def test_levels_and_only(self):
        tasks, _ = load(write(task("a") + task("b") + task("c", ["a"]) + task("d", ["c", "b"]) + task("e", ["a"])))
        self.assertEqual(levels(tasks), {"a": 1, "b": 1, "c": 2, "d": 3, "e": 2})
        self.assertEqual([t.name for t in only(tasks, "d")], ["a", "b", "c", "d"])
        with self.assertRaises(PipelineError):
            only(tasks, "z")


if __name__ == "__main__":
    unittest.main()
