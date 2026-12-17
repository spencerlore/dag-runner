import contextlib
import io
import json
import shutil
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path

from dag_runner import last_run, load, run
from dag_runner.__main__ import main

PY = sys.executable


def py(code):
    """A command that runs a line of Python, the same way in cmd.exe and sh."""
    return f'"{PY}" -c "{code}"'


def pipeline(folder, *tasks, workers=2):
    lines = [f"workers = {workers}"]
    for name, code, *more in tasks:
        lines += ["[[task]]", f"name = {json.dumps(name)}", f"command = {json.dumps(py(code))}"]
        lines += [f"{k} = {json.dumps(v)}" for k, v in (more[0] if more else {}).items()]
    path = Path(folder, "p.toml")
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


def go(path, **kw):
    tasks, workers = load(path)
    return run(path, tasks, workers, say=lambda line: None, **kw)


class RunTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def test_a_run_and_its_state_file(self):
        path = pipeline(self.dir, ("a", "print('hello')"), ("b", "import time; time.sleep(0.3)", {"needs": ["a"]}))
        state = go(path)
        self.assertEqual((state["result"], [t["state"] for t in state["tasks"].values()]), ("ok", ["ok", "ok"]))
        self.assertEqual(last_run(path), state)
        a, b = state["tasks"]["a"]["attempts"][0], state["tasks"]["b"]["attempts"][0]
        self.assertLessEqual(a["end"], b["start"])
        self.assertGreaterEqual(b["end"] - b["start"], 0.3)
        self.assertEqual(Path(path.parent, ".dag-runner", "p", state["run"], "a.log").read_text().strip(), "hello")

    def test_commands_run_in_the_folder_of_the_file(self):
        path = pipeline(self.dir, ("a", "open('here.txt', 'w').write('x')"))
        go(path)
        self.assertTrue(Path(self.dir, "here.txt").exists())

    def test_the_worker_limit_holds_with_real_processes(self):
        sleep = "import time; time.sleep(0.4)"
        state = go(pipeline(self.dir, *[(f"t{i}", sleep) for i in range(6)], workers=2))
        tries = [a for t in state["tasks"].values() for a in t["attempts"]]
        for a in tries:
            self.assertLessEqual(sum(b["start"] <= a["start"] < b["end"] for b in tries), 2)
        self.assertGreaterEqual(max(a["end"] for a in tries), 1.2)

    def test_retries_wait_and_see_their_number(self):
        code = "import os, sys; sys.exit(int(os.environ['DAG_ATTEMPT']) < 3)"
        state = go(pipeline(self.dir, ("a", code, {"retries": 2, "retry_wait": 0.3})))
        tries = state["tasks"]["a"]["attempts"]
        self.assertEqual([t["outcome"] for t in tries], ["failed", "failed", "ok"])
        self.assertGreaterEqual(tries[1]["start"] - tries[0]["end"], 0.3)

    def test_a_failure_skips_downstream_and_leaves_the_rest(self):
        state = go(pipeline(self.dir, ("bad", "import sys; sys.exit(3)"), ("after", "pass", {"needs": ["bad"]}),
                            ("other", "import time; time.sleep(0.3)")))
        self.assertEqual({n: t["state"] for n, t in state["tasks"].items()}, {"bad": "failed", "after": "skipped", "other": "ok"})
        self.assertEqual(state["result"], "failed")

    def test_a_timeout_ends_the_whole_tree(self):
        # the task starts a child of its own, which would write a file if it lived
        Path(self.dir, "slow.py").write_text(textwrap.dedent("""
            import subprocess, sys
            subprocess.run([sys.executable, "-c", "import time; time.sleep(2); open('late.txt', 'w')"])
        """))
        began = time.monotonic()
        state = go(pipeline(self.dir, ("slow", "import runpy; runpy.run_path('slow.py')", {"timeout": 0.5})))
        self.assertLess(time.monotonic() - began, 1.8)
        self.assertEqual((state["tasks"]["slow"]["state"], state["tasks"]["slow"]["attempts"][0]["outcome"]), ("failed", "timeout"))
        time.sleep(2.5)
        self.assertFalse(Path(self.dir, "late.txt").exists())

    def test_ctrl_c_stops_cleanly(self):
        path = pipeline(self.dir, ("fast", "pass"), ("long", "import time; time.sleep(30)"), ("later", "pass", {"needs": ["long"]}))
        tasks, workers = load(path)

        def say(line):
            if "start    long" in line:
                raise KeyboardInterrupt

        began = time.monotonic()
        state = run(path, tasks, workers, say=say)
        self.assertLess(time.monotonic() - began, 10)
        self.assertEqual(state["result"], "stopped")
        self.assertEqual((state["tasks"]["long"]["state"], state["tasks"]["later"]["state"]), ("stopped", "stopped"))
        self.assertEqual(last_run(path)["result"], "stopped")

    def test_the_state_file_after_a_crash_part_way(self):
        path = pipeline(self.dir, ("first", "pass"), ("second", "import time; time.sleep(5)", {"needs": ["first"]}),
                        ("third", "pass", {"needs": ["second"]}), workers=1)
        runner = subprocess.Popen([PY, "-m", "dag_runner", "run", str(path)], cwd=Path(__file__).parents[1],
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            for _ in range(200):
                state = last_run(path)
                if state and state["tasks"]["second"]["state"] == "running":
                    break
                time.sleep(0.05)
            runner.kill()  # no chance to tidy up
            runner.wait()
        finally:
            if runner.poll() is None:
                runner.kill()
        state = last_run(path)
        self.assertEqual(state["result"], "running")
        self.assertEqual([t["state"] for t in state["tasks"].values()], ["ok", "running", "waiting"])
        # and a rerun picks it up from there, once the slow task is fixed
        path.write_text(path.read_text().replace("time.sleep(5)", "time.sleep(0)"))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(main(["rerun", str(path)]), 0)
        self.assertEqual([t["state"] for t in last_run(path)["tasks"].values()], ["kept", "ok", "ok"])
        self.assertEqual(last_run(path)["after"], state["run"])


class CommandTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def call(self, *args):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = main(list(args))
        return code, out.getvalue(), err.getvalue()

    def test_plan(self):
        path = pipeline(self.dir, ("a", "pass"), ("b", "pass", {"needs": ["a"]}), ("c", "pass"), ("d", "pass", {"needs": ["b", "c"]}))
        self.assertEqual(self.call("plan", str(path))[1], "  1  a\n  1  c\n  2  b  after a\n  3  d  after b, c\n\n4 tasks in 3 levels, 2 at once\n")
        self.assertEqual(self.call("plan", str(path), "--only", "b")[1], "  1  a\n  2  b  after a\n\n2 tasks in 2 levels, 2 at once\n")

    def test_exit_codes_and_rerun(self):
        flag = Path(self.dir, "fixed")
        path = pipeline(self.dir, ("a", "pass"), ("b", "import os, sys; sys.exit(not os.path.exists('fixed'))", {"needs": ["a"]}),
                        ("c", "pass", {"needs": ["b"]}), ("d", "pass"))
        code, out, _ = self.call("run", str(path), "--workers", "1")
        self.assertEqual(code, 1)
        self.assertIn("FAILED   b  exit code 1", out)
        self.assertIn("critical path: a ", out)
        flag.touch()
        code, out, _ = self.call("rerun", str(path))
        self.assertEqual(code, 0)
        self.assertEqual([line.split()[-1] for line in out.splitlines() if " start " in line], ["b", "c"])
        self.assertEqual(self.call("rerun", str(path))[1], "nothing to repeat: the last run went through\n")
        shown = self.call("show", str(path))[1]
        self.assertTrue(shown.startswith(f"run {last_run(path)['run']}  ok in "))
        self.assertIn("a  kept", shown)

    def test_only_runs_a_task_and_what_it_needs_and_rerun_remembers(self):
        path = pipeline(self.dir, ("a", "pass"), ("b", "import sys; sys.exit(1)", {"needs": ["a"]}), ("c", "pass"))
        self.assertEqual(self.call("run", str(path), "--only", "b")[0], 1)
        self.assertEqual(list(last_run(path)["tasks"]), ["a", "b"])
        self.call("rerun", str(path))
        self.assertEqual(list(last_run(path)["tasks"]), ["a", "b"])

    def test_a_bad_file_exits_with_2(self):
        path = pipeline(self.dir, ("a", "pass", {"needs": ["b"]}), ("b", "pass", {"needs": ["a"]}))
        self.assertEqual(self.call("run", str(path)), (2, "", "dag-runner: these tasks need each other in a circle: a -> b -> a\n"))
        self.assertEqual(self.call("show", str(path))[::2], (2, "dag-runner: there is no earlier run of " + str(path) + "\n"))
        self.assertEqual(self.call("run", str(Path(self.dir, "nope.toml")))[0], 2)


if __name__ == "__main__":
    unittest.main()
