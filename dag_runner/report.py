import math

WIDTH = 40
MARKS = {"ok": "=", "failed": "x", "timeout": "x", "stopped": "/", None: "="}


def span(task):
    """From the first start to the last end, with the waits between tries. None if it never ran."""
    attempts = task["attempts"]
    if not attempts:
        return None
    return attempts[0]["start"], attempts[-1]["end"] if attempts[-1]["end"] is not None else attempts[-1]["start"]


def length(tasks):
    return max((s[1] for t in tasks.values() if (s := span(t))), default=0)


def critical_path(tasks):
    """The chain that set the length of the run, as (name, waited, took, why) from the start, where why
    is how a step waited on the one before it: "needs", "worker" or None. It walks back from the try
    that ended last, each time to whatever that try was waiting for when it started: the need that
    ended last, its own try before, or the try that gave it its worker, whichever ended later."""
    tries = [(n, k, a) for n, t in tasks.items() for k, a in enumerate(t["attempts"]) if a["end"] is not None]
    chain, at = [], max(tries, key=lambda x: x[2]["end"], default=None)
    while at:
        name, k, a = at
        last = lambda n: tasks[n]["attempts"][-1]
        waits = [(last(n)["end"], (n, len(tasks[n]["attempts"]) - 1, last(n)), "needs") for n in tasks[name]["needs"] if tasks[n]["attempts"]]
        if k:
            waits.append((tasks[name]["attempts"][k - 1]["end"], (name, k - 1, tasks[name]["attempts"][k - 1]), "retry"))
        # a try that began strictly earlier, so two that took no time at all cannot point at each other
        waits += [(b["end"], x, "worker") for x in tries if (b := x[2])["worker"] == a["worker"] and b["end"] <= a["start"] and b["start"] < a["start"]]
        end, before, why = max(waits, key=lambda w: w[0], default=(0, None, None))
        if chain and chain[-1][0] == name:  # tries of one task in a row are one step
            chain[-1] = (name, a["start"] - end, chain[-1][1] + chain[-1][2] + a["end"] - a["start"], why if before else None)
        else:
            chain.append((name, a["start"] - end, a["end"] - a["start"], why if before else None))
        at = before
    return chain[::-1]


def bar(task, total):
    """One character is a slice of the run: = running, x a try that failed, . waiting to try again."""
    cells = [" "] * WIDTH

    def paint(start, end, mark):
        first = min(WIDTH - 1, int(start / total * WIDTH)) if total else 0
        last = max(first + 1, min(WIDTH, math.ceil(end / total * WIDTH))) if total else 1
        cells[first:last] = mark * (last - first)

    if s := span(task):
        paint(*s, ".")
    for a in task["attempts"]:
        paint(a["start"], a["end"] if a["end"] is not None else total, MARKS[a["outcome"]])
    return "".join(cells)


def note(task):
    if task["state"] == "skipped":
        return f"needs {task['because']}"
    if task["state"] == "kept":
        return "done by an earlier run"
    if not (s := span(task)):
        return ""
    tries = len(task["attempts"])
    late = ", timed out" if task["state"] == "failed" and task["attempts"][-1]["outcome"] == "timeout" else ""
    return f"{s[1] - s[0]:.1f}s" + (f", {tries} tries" if tries > 1 else "") + late


def timeline(run):
    tasks, total = run["tasks"], length(run["tasks"])
    how = {"running": "has not finished: it is still going, or the runner was killed"}.get(run["result"], f"{run['result']} in {total:.1f}s")
    out = [f"run {run['run']}  {how}, {run['workers']} at once", ""]
    wide = max(map(len, tasks))
    out += [f"{n.ljust(wide)}  {t['state']:8}  |{bar(t, total)}|  {note(t)}".rstrip() for n, t in tasks.items()]
    if chain := critical_path(tasks):
        steps = [f"{name} {took:.1f}s" + (" (once a worker was free)" if why == "worker" else "") + (f" after {waited:.1f}s idle" if waited >= 0.05 else "")
                 for name, waited, took, why in chain]
        out += ["", "critical path: " + " > ".join(steps)]
    return "\n".join(out)
