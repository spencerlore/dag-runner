"""Stands in for real work: waits, says what it did, and fails when told to."""
import argparse
import os
import sys
import time
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("what")
p.add_argument("seconds", type=float)
p.add_argument("--fail-first", action="store_true", help="fail on the first try")
p.add_argument("--wants", help="fail unless this file is there")
args = p.parse_args()

time.sleep(args.seconds)
if args.fail_first and os.environ.get("DAG_ATTEMPT") == "1":
    sys.exit(f"{args.what}: the server did not answer")
if args.wants and not Path(args.wants).exists():
    sys.exit(f"{args.what}: there is no {args.wants}")
print(f"{args.what}: done")
