import argparse
import sys

from .pipeline import PipelineError, levels, load, only
from .report import timeline
from .run import last_run, run
from .scheduler import keep


def plan(tasks, workers):
    level = levels(tasks)
    wide = max(len(t.name) for t in tasks)
    rows = []
    for t in sorted(tasks, key=lambda t: level[t.name]):  # sorted keeps the order of the file within a level
        rows.append(f"{level[t.name]:3}  {t.name.ljust(wide)}  {'after ' + ', '.join(t.needs) if t.needs else ''}".rstrip())
    return "\n".join([*rows, "", f"{len(tasks)} tasks in {max(level.values())} levels, {workers} at once"])


def at_least_one(text):
    if not text.isdigit() or int(text) < 1:
        raise argparse.ArgumentTypeError("should be a whole number, 1 or more")
    return int(text)


def main(argv=None):
    p = argparse.ArgumentParser(prog="dag-runner", description="Run the tasks in a TOML file in the order they need each other.")
    sub = p.add_subparsers(dest="verb", required=True)
    for verb, about in [("run", "run everything"), ("rerun", "repeat only what failed, was skipped or never ran last time"),
                        ("plan", "check the file and print the order, without running it"), ("show", "print the last run")]:
        s = sub.add_parser(verb, help=about)
        s.add_argument("pipeline", help="a TOML file")
        if verb in ("run", "rerun"):
            s.add_argument("--workers", type=at_least_one, help="how many tasks at once, instead of what the file says")
        if verb in ("run", "plan"):
            s.add_argument("--only", metavar="TASK", help="this task and what it needs")
    args = p.parse_args(argv)
    try:
        before = last_run(args.pipeline) if args.verb in ("rerun", "show") else None
        if args.verb in ("rerun", "show") and not before:
            raise PipelineError(f"there is no earlier run of {args.pipeline}")
        if args.verb == "show":
            print(timeline(before))
            return 0
        tasks, workers = load(args.pipeline)
        workers = getattr(args, "workers", None) or workers
        target = before["only"] if before else args.only
        if target:
            tasks = only(tasks, target)
        if args.verb == "plan":
            print(plan(tasks, workers))
            return 0
        kept = keep(tasks, before["tasks"]) if before else ()
        if len(kept) == len(tasks):
            print("nothing to repeat: the last run went through")
            return 0
        state = run(args.pipeline, tasks, workers, kept, target, before and before["run"], say=lambda line: print(line, flush=True))
    except PipelineError as e:
        for line in str(e).splitlines():
            print(f"dag-runner: {line}", file=sys.stderr)
        return 2
    print("\n" + timeline(state))
    return 0 if state["result"] == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())
