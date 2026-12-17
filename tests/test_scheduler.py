import random
import unittest

from dag_runner import Scheduler, Task, critical_path, keep


def chain(*specs):
    return [Task(name, "x", tuple(needs.split()) if needs else ()) for name, needs in specs]


def simulate(tasks, workers, plan, kept=()):
    """Runs the scheduler on a pretend clock. plan[name] is a list of (seconds, outcome) per try."""
    s, clock, running, tries = Scheduler(tasks, workers, kept), 0.0, {}, {t.name: 0 for t in tasks}
    log = []
    while s.result == "running":
        for name in s.start(clock):
            seconds, outcome = plan[name][min(tries[name], len(plan[name]) - 1)]
            tries[name] += 1
            running[name] = (clock + seconds, outcome)
            log.append(("start", name, s.attempts[name][-1]["worker"], dict(s.state)))
        wake = s.wake()  # a retry that is due but has no worker yet waits for the next end
        times = [end for end, _ in running.values()] + ([wake] if wake is not None and wake > clock else [])
        clock = min(times)
        for name, (end, outcome) in sorted(running.items()):
            if end <= clock:
                del running[name]
                s.finish(name, outcome, clock)
                log.append(("end", name, s.attempts[name][-1]["worker"], dict(s.state)))
    return s, log


class SchedulerTests(unittest.TestCase):
    tasks = chain(("a", ""), ("b", ""), ("c", "a"), ("d", "a b"), ("e", "c d"), ("f", ""))

    def test_tasks_start_as_their_needs_finish(self):
        s = Scheduler(self.tasks, 4)
        self.assertEqual(s.start(0), ["a", "b", "f"])
        self.assertEqual(s.start(0), [])
        s.finish("a", "ok", 1)
        self.assertEqual(s.start(1), ["c"])
        s.finish("b", "ok", 2)
        self.assertEqual(s.start(2), ["d"])

    def test_the_worker_limit_and_the_order_of_the_file(self):
        s = Scheduler(self.tasks, 2)
        self.assertEqual(s.start(0), ["a", "b"])
        s.finish("b", "ok", 1)
        self.assertEqual(s.start(1), ["f"])
        self.assertEqual([a["worker"] for n in "abf" for a in s.attempts[n]], [1, 2, 2])

    def test_a_retry_waits_and_gives_its_worker_back(self):
        tasks = [Task("a", "x", retries=2, retry_wait=5), Task("b", "x")]
        s = Scheduler(tasks, 1)
        self.assertEqual(s.start(0), ["a"])
        s.finish("a", "timeout", 1)
        self.assertEqual((s.state["a"], s.wake()), ("retrying", 6))
        self.assertEqual(s.start(1), ["b"])
        s.finish("b", "ok", 2)
        self.assertEqual(s.start(5.9), [])
        self.assertEqual(s.start(6), ["a"])
        s.finish("a", "failed", 7)
        self.assertEqual(s.start(12), ["a"])
        s.finish("a", "failed", 13)
        self.assertEqual((s.state["a"], len(s.attempts["a"]), s.result), ("failed", 3, "failed"))

    def test_a_failure_skips_only_what_is_downstream(self):
        s, _ = simulate(self.tasks, 2, {n: [(1, "failed" if n == "a" else "ok")] for n in "abcdef"})
        self.assertEqual(s.state, {"a": "failed", "b": "ok", "c": "skipped", "d": "skipped", "e": "skipped", "f": "ok"})
        self.assertEqual(s.because, {"c": "a", "d": "a", "e": "a"})

    def test_stop(self):
        s = Scheduler(self.tasks, 2)
        s.start(0)
        s.stop(3)
        self.assertEqual(set(s.state.values()), {"stopped"})
        self.assertEqual(s.attempts["a"][0]["outcome"], "stopped")
        self.assertEqual(s.result, "stopped")

    def test_finishing_what_is_not_running_is_a_mistake(self):
        with self.assertRaises(ValueError):
            Scheduler(self.tasks, 2).finish("e", "ok", 1)

    def test_kept_tasks_count_as_done(self):
        s = Scheduler(self.tasks, 4, kept={"a", "b"})
        self.assertEqual(s.start(0), ["c", "d", "f"])

    def test_keep_runs_again_whatever_needs_something_that_runs_again(self):
        before = {"a": {"state": "failed"}, "b": {"state": "ok"}, "c": {"state": "skipped"}, "d": {"state": "ok"},
                  "e": {"state": "kept"}, "f": {"state": "ok"}}
        self.assertEqual(keep(self.tasks, before), {"b", "f"})

    def test_critical_path(self):
        s, _ = simulate(self.tasks, 1, {"a": [(2, "ok")], "b": [(1, "ok")], "c": [(1, "ok")], "d": [(3, "ok")], "e": [(1, "ok")], "f": [(1, "ok")]})
        # one worker, in the order of the file: a 0-2, b 2-3, c 3-4, d 4-7, e 7-8, f 8-9
        self.assertEqual(critical_path(s.record()), [("a", 0, 2, None), ("b", 0, 1, "worker"), ("c", 0, 1, "worker"),
                                                     ("d", 0, 3, "worker"), ("e", 0, 1, "needs"), ("f", 0, 1, "worker")])
        s, _ = simulate(self.tasks, 4, {"a": [(2, "ok")], "b": [(1, "ok")], "c": [(1, "ok")], "d": [(3, "ok")], "e": [(1, "ok")], "f": [(1, "ok")]})
        self.assertEqual(critical_path(s.record()), [("a", 0, 2, None), ("d", 0, 3, "needs"), ("e", 0, 1, "needs")])


class RandomRuns(unittest.TestCase):
    def test_random_pipelines(self):
        rnd = random.Random(5)
        for case in range(400):
            n, workers = rnd.randint(1, 14), rnd.randint(1, 4)
            tasks = [Task(f"t{i}", "x", tuple(f"t{j}" for j in range(i) if rnd.random() < 0.25),
                          retries=rnd.choice([0, 0, 1, 2]), retry_wait=rnd.choice([0, 0.5, 3])) for i in range(n)]
            rnd.shuffle(tasks)
            outcomes = ["ok"] * 6 + ["failed", "timeout"]
            plan = {t.name: [(rnd.choice([0, 0.5, 1, 2.5]), rnd.choice(outcomes)) for _ in range(3)] for t in tasks}
            kept = {t.name for t in tasks if not t.needs and rnd.random() < 0.1}
            with self.subTest(case=case):
                s, log = simulate(tasks, workers, plan, kept)
                needs = {t.name: t.needs for t in tasks}
                # in the order things happened: no task starts before its needs are done, never more
                # than the workers at once, and no worker doing two things
                busy = {}
                for what, name, worker, after in log:
                    if what == "start":
                        self.assertTrue(all(after[n] in ("ok", "kept") for n in needs[name]), f"{name} started early")
                        self.assertNotIn(worker, busy)
                        self.assertTrue(1 <= worker <= workers)
                        busy[worker] = name
                    else:
                        self.assertEqual(busy.pop(worker), name)
                for name, state in s.state.items():
                    self.assertIn(state, ("ok", "kept", "failed", "skipped"))
                    ancestors_ok = all(s.state[m] in ("ok", "kept") for m in needs[name])
                    if state == "skipped":
                        self.assertFalse(ancestors_ok)
                        self.assertEqual(s.attempts[name], [])
                    if state in ("ok", "failed"):
                        self.assertTrue(ancestors_ok)
                        last = s.attempts[name][-1]["outcome"]
                        self.assertEqual(last == "ok", state == "ok")
                        self.assertLessEqual(len(s.attempts[name]), s.tasks[name].retries + 1)
                # the critical path accounts for the whole run
                record = s.record()
                path = critical_path(record)
                if path:
                    total = max(a["end"] for v in s.attempts.values() for a in v)
                    self.assertAlmostEqual(sum(w + t for _, w, t, _ in path), total)
                    self.assertTrue(all(w >= 0 for _, w, _, _ in path))

    def test_with_enough_workers_the_run_is_its_longest_chain(self):
        rnd = random.Random(8)
        for _ in range(200):
            n = rnd.randint(1, 12)
            tasks = [Task(f"t{i}", "x", tuple(f"t{j}" for j in range(i) if rnd.random() < 0.3)) for i in range(n)]
            took = {t.name: rnd.randint(1, 5) for t in tasks}
            longest = {}
            for t in tasks:
                longest[t.name] = took[t.name] + max((longest[m] for m in t.needs), default=0)
            s, _ = simulate(tasks, n, {t.name: [(took[t.name], "ok")] for t in tasks})
            path = critical_path(s.record())
            self.assertEqual(sum(t for _, _, t, _ in path), max(longest.values()))
            self.assertTrue(all(w == 0 for _, w, _, _ in path))


if __name__ == "__main__":
    unittest.main()
