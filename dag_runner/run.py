# Runs the commands. One loop owns the scheduler and the state file; a thread per running task
# only waits for its process and reports back through a queue.
import json
import os
import queue
import subprocess
import threading
import time
from datetime import datetime
from pathlib import Path

from .scheduler import Scheduler

WINDOWS = os.name == "nt"


def folder(pipeline):
    return Path(pipeline).parent / ".dag-runner" / Path(pipeline).stem


def last_run(pipeline):
    """The newest run's state, or None."""
    for path in sorted(folder(pipeline).glob("*/state.json"), reverse=True):
        return json.loads(path.read_text(encoding="utf-8"))
    return None


def new_folder(pipeline):
    now = datetime.now()
    while True:
        path = folder(pipeline) / now.strftime("%Y%m%d-%H%M%S-%f")[:-3]
        try:
            path.mkdir(parents=True)
            return path
        except FileExistsError:
            now = datetime.now()


def write(path, state):
    """Whole or not at all, so a crash leaves the last good state behind."""
    spare = path.with_suffix(".tmp")
    spare.write_text(json.dumps(state, indent=2), encoding="utf-8")
    for wait in (0.01, 0.05, 0.2, None):
        try:
            return os.replace(spare, path)
        except PermissionError:  # Windows, while something else has the file open
            if wait is None:
                raise
            time.sleep(wait)


def spawn(task, cwd, log, attempt):
    env = {**os.environ, "DAG_ATTEMPT": str(attempt)}
    # A group of its own, so the whole tree can be ended and Ctrl-C reaches only the runner
    own = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if WINDOWS else {"start_new_session": True}
    return subprocess.Popen(task.command, shell=True, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log, **own)


def end(process):
    """The shell is only the parent of what the task started, so everything under it goes too."""
    if WINDOWS:
        subprocess.run(["taskkill", "/T", "/F", "/PID", str(process.pid)], capture_output=True)
    else:
        try:
            os.killpg(process.pid, 9)
        except ProcessLookupError:
            pass
    process.wait()


def run(pipeline, tasks, workers, kept=(), only=None, after=None, say=print):
    """Runs the tasks and returns the final state, which is also on disk after every change."""
    home, began = new_folder(pipeline), time.monotonic()
    clock = lambda: round(time.monotonic() - began, 3)
    scheduler, events, running = Scheduler(tasks, workers, kept), queue.Queue(), {}
    state = {"run": home.name, "pipeline": Path(pipeline).name, "started": datetime.now().isoformat(timespec="seconds"),
             "result": "running", "workers": workers, "only": only, "after": after}

    def save():
        state.update(result=scheduler.result, tasks=scheduler.record())
        write(home / "state.json", state)

    def watch(task, process, log):
        try:
            code = process.wait(task.timeout)
            outcome = "ok" if code == 0 else "failed"
        except subprocess.TimeoutExpired:
            end(process)
            code, outcome = None, "timeout"
        log.close()
        events.put((task, outcome, code))

    def launch(name):
        task, attempt = scheduler.tasks[name], len(scheduler.attempts[name])
        log = open(home / f"{name}.log", "ab")
        running[name] = spawn(task, Path(pipeline).resolve().parent, log, attempt)
        threading.Thread(target=watch, args=(task, running[name], log), daemon=True).start()
        say(f"{clock():6.1f}s  start    {name}" + (f"  (try {attempt} of {task.retries + 1})" if attempt > 1 else ""))

    def settle(task, outcome, code):
        del running[task.name]
        scheduler.finish(task.name, outcome, clock())
        why = f"ran past {task.timeout:g}s" if outcome == "timeout" else f"exit code {code}"
        now = scheduler.state[task.name]
        if now == "ok":
            say(f"{clock():6.1f}s  ok       {task.name}")
        elif now == "retrying":
            say(f"{clock():6.1f}s  retry    {task.name}  {why}, again in {task.retry_wait:g}s")
        else:
            say(f"{clock():6.1f}s  FAILED   {task.name}  {why}, see {home / task.name}.log")
            for name, because in scheduler.because.items():
                if because == task.name:
                    say(f"{clock():6.1f}s  skip     {name}")

    save()
    try:
        while scheduler.result == "running":
            if started := scheduler.start(clock()):
                save()
            for name in started:
                launch(name)
            wake = scheduler.wake()
            # Never longer than a moment: on Windows a Ctrl-C is not seen while this waits
            wait = 0.2 if wake is None else min(0.2, max(0.001, wake - clock()))
            try:
                settle(*events.get(timeout=wait))
                save()
            except queue.Empty:
                pass
    except BaseException as e:  # Ctrl-C, or a fault of our own: either way nothing is left running
        scheduler.stop(clock())
        save()
        for process in list(running.values()):
            end(process)
        if not isinstance(e, KeyboardInterrupt):
            raise
        say(f"{clock():6.1f}s  stopped")
    return state
