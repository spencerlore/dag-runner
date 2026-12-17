# Reads the pipeline file and refuses one that cannot run, before anything does.
import re
import tomllib
from dataclasses import dataclass
from pathlib import Path

NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*\Z")  # a task's name is also the name of its log file


class PipelineError(Exception):
    pass


@dataclass(frozen=True)
class Task:
    name: str
    command: str = ""
    needs: tuple = ()
    retries: int = 0
    retry_wait: float = 0
    timeout: float | None = None


def number(value, least=0):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and value >= least


CHECKS = {
    "name": (lambda v: isinstance(v, str) and NAME.match(v), "made of letters, digits, _ . and -"),
    "command": (lambda v: isinstance(v, str) and v.strip(), "the command to run"),
    "needs": (lambda v: isinstance(v, list) and all(isinstance(n, str) for n in v), "a list of task names"),
    "retries": (lambda v: number(v) and isinstance(v, int), "a whole number, 0 or more"),
    "retry_wait": (number, "a number of seconds"),
    "timeout": (lambda v: number(v) and v > 0, "a number of seconds above 0"),
}


def load(path):
    """The tasks in a pipeline file, in order, and how many may run at once."""
    try:
        data = tomllib.loads(Path(path).read_text(encoding="utf-8-sig"))
    except OSError as e:
        raise PipelineError(f"cannot read {path}: {e.strerror}") from None
    except (tomllib.TOMLDecodeError, UnicodeDecodeError) as e:
        raise PipelineError(f"{path} is not valid TOML: {e}") from None

    problems = [f"there is no setting called {k}" for k in data if k not in ("workers", "task")]
    workers = data.get("workers", 4)
    if not number(workers, 1) or not isinstance(workers, int):
        problems.append("workers should be a whole number, 1 or more")
    entries = data.get("task", [])
    if not isinstance(entries, list) or not entries:
        raise PipelineError("there are no tasks. Each one starts with [[task]]")

    tasks = []
    for n, entry in enumerate(entries, 1):
        who = entry.get("name") if isinstance(entry.get("name"), str) else f"task number {n}"
        wrong = [f"{who} has no {k}" for k in ("name", "command") if k not in entry]
        for key, value in entry.items():
            if key not in CHECKS:
                wrong.append(f"{who} has a setting called {key}, which means nothing")
            elif not CHECKS[key][0](value):
                wrong.append(f"{who}: {key} should be {CHECKS[key][1]}")
        problems += wrong
        if not wrong:
            tasks.append(Task(**{**entry, "needs": tuple(dict.fromkeys(entry.get("needs", [])))}))
    if not problems:
        problems = check(tasks)
    if problems:
        raise PipelineError("\n".join(problems))
    return tasks, workers


def check(tasks):
    names = [t.name for t in tasks]
    problems = [f"there are {names.count(n)} tasks called {n}" for n in dict.fromkeys(names) if names.count(n) > 1]
    problems += [f"{t.name} needs {n}, and there is no task called that" for t in tasks for n in t.needs if n not in names]
    if not problems and (loop := cycle(tasks)):
        problems.append("these tasks need each other in a circle: " + " -> ".join(loop))
    return problems


def cycle(tasks):
    """A chain of tasks that leads back to its start, each needing the next, or None."""
    needs, done = {t.name: t.needs for t in tasks}, set()
    for first in needs:
        path, left = [first], [iter(needs[first])]  # a stack of its own, so a long chain is fine
        while path:
            name = next(left[-1], None)
            if name is None:
                done.add(path.pop())
                left.pop()
            elif name in path:
                return [*path[path.index(name):], name]
            elif name not in done:
                path.append(name)
                left.append(iter(needs[name]))
    return None


def only(tasks, name):
    """A task and everything it needs, however far back."""
    by_name = {t.name: t for t in tasks}
    if name not in by_name:
        raise PipelineError(f"there is no task called {name}")
    wanted, left = set(), [name]
    while left:
        n = left.pop()
        if n not in wanted:
            wanted.add(n)
            left += by_name[n].needs
    return [t for t in tasks if t.name in wanted]


def levels(tasks):
    """How many steps in each task is: 1 needs nothing, 2 needs something from 1, and so on."""
    by_name, level = {t.name: t for t in tasks}, {}
    while len(level) < len(tasks):
        for t in by_name.values():
            if t.name not in level and all(n in level for n in t.needs):
                level[t.name] = 1 + max((level[n] for n in t.needs), default=0)
    return level
