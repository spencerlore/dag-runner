# Decides what runs next. It starts no processes and reads no clock: it is told the time and what
# has finished, and answers with the tasks to start. So it can be tested without waiting for anything.

GOOD = ("ok", "kept")
FINAL = ("ok", "kept", "failed", "skipped", "stopped")


class Scheduler:
    def __init__(self, tasks, workers, kept=()):
        self.tasks = {t.name: t for t in tasks}
        self.workers = workers
        # waiting, running, retrying, then one of FINAL. A kept task was done by an earlier run.
        self.state = {n: "kept" if n in kept else "waiting" for n in self.tasks}
        self.attempts = {n: [] for n in self.tasks}
        self.because = {}  # skipped task -> the failed one it was waiting on
        self.due = {}  # retrying task -> when it may start again

    def start(self, now):
        """The tasks to start now, in the order of the file, and marks them as running."""
        started = []
        busy = {self.attempts[n][-1]["worker"] for n, s in self.state.items() if s == "running"}
        for name in self.tasks:
            if len(busy) >= self.workers:
                break
            if self.ready(name, now):
                worker = next(w for w in range(1, self.workers + 1) if w not in busy)
                busy.add(worker)
                self.state[name] = "running"
                self.attempts[name].append({"worker": worker, "start": now, "end": None, "outcome": None})
                started.append(name)
        return started

    def ready(self, name, now):
        if self.state[name] == "retrying":
            return self.due[name] <= now
        return self.state[name] == "waiting" and all(self.state[n] in GOOD for n in self.tasks[name].needs)

    def finish(self, name, outcome, now):
        """One attempt is over: ok, failed or timeout."""
        if self.state[name] != "running":
            raise ValueError(f"{name} is {self.state[name]}, not running")
        self.attempts[name][-1].update(end=now, outcome=outcome)
        task = self.tasks[name]
        if outcome == "ok":
            self.state[name] = "ok"
        elif len(self.attempts[name]) <= task.retries:
            self.state[name] = "retrying"  # and gives its worker back while it waits
            self.due[name] = now + task.retry_wait
        else:
            self.state[name] = "failed"
            self.skip(name)

    def skip(self, failed):
        lost = {failed}
        while more := [n for n, t in self.tasks.items() if n not in lost and lost.intersection(t.needs)]:
            lost.update(more)
        for name in self.tasks:
            if name in lost and self.state[name] == "waiting":
                self.state[name], self.because[name] = "skipped", failed

    def stop(self, now):
        for name, state in self.state.items():
            if state == "running":
                self.attempts[name][-1].update(end=now, outcome="stopped")
            if state not in FINAL:
                self.state[name] = "stopped"

    def wake(self):
        """When the next retry is due, if one is waiting."""
        return min((self.due[n] for n, s in self.state.items() if s == "retrying"), default=None)

    @property
    def result(self):
        states = set(self.state.values())
        if not states <= set(FINAL):
            return "running"
        return next((s for s in ("stopped", "failed") if s in states), "ok")

    def record(self):
        return {n: {"state": self.state[n], "needs": list(t.needs), "attempts": self.attempts[n],
                    **({"because": self.because[n]} if n in self.because else {})} for n, t in self.tasks.items()}


def keep(tasks, before):
    """What a rerun can leave alone: tasks that went well last time, unless something they need is run again."""
    kept = {t.name for t in tasks if before.get(t.name, {}).get("state") in GOOD}
    while again := {t.name for t in tasks if t.name in kept and not kept.issuperset(t.needs)}:
        kept -= again
    return kept
