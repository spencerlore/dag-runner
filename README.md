# dag-runner

A small task runner. You describe a pipeline in one TOML file: tasks, the shell command for each,
and which tasks each one needs first. It runs them as soon as what they need is done, a few at a
time, retries the ones that fail, and keeps a record of every run so it can repeat just the part
that went wrong.

It is the core of what a scheduler like Airflow does for one machine and one file, without the
server, the database or the web page.

## Use it

Needs Python 3.11 or newer and nothing else. From a copy of this repo:

```
pip install .
```

Or skip the install and run it from the repo folder as `python -m dag_runner`.

A pipeline looks like this:

```toml
workers = 3                # how many tasks at once (default 4)

[[task]]
name = "extract_customers"
command = "python job.py customers 0.6"
retries = 2                # tries after the first one fails
retry_wait = 0.5           # seconds between tries
timeout = 600              # seconds before the task is ended and counts as failed

[[task]]
name = "load_sales"
command = "python job.py sales 0.8"
needs = ["extract_orders", "extract_customers"]
```

`examples/daily.toml` is a made-up daily load of eight tasks. Every command in it is a stand-in
that waits a moment. One fails on its first try, and one fails until a file it wants is there.

Check it and see the order without running anything:

```
$ dag-runner plan examples/daily.toml
  1  extract_orders
  1  extract_customers
  1  extract_payments
  2  load_sales         after extract_orders, extract_customers
  2  load_payments      after extract_payments
  3  check_sales        after load_sales
  4  sales_report       after check_sales
  4  finance_report     after check_sales, load_payments

8 tasks in 4 levels, 3 at once
```

Run it:

```
$ dag-runner run examples/daily.toml
   0.0s  start    extract_orders
   0.0s  start    extract_customers
   0.0s  start    extract_payments
   0.5s  FAILED   extract_payments  exit code 1, see examples\.dag-runner\daily\20261217-140257-668\extract_payments.log
   0.5s  skip     load_payments
   0.5s  skip     finance_report
   0.8s  retry    extract_customers  exit code 1, again in 0.5s
   1.3s  start    extract_customers  (try 2 of 3)
   1.3s  ok       extract_orders
   2.0s  ok       extract_customers
   2.0s  start    load_sales
   2.9s  ok       load_sales
   3.0s  start    check_sales
   3.4s  ok       check_sales
   3.4s  start    sales_report
   4.3s  ok       sales_report

run 20261217-140257-668  failed in 4.3s, 3 at once

extract_orders     ok        |=============                           |  1.3s
extract_customers  ok        |xxxxxxxx....=======                     |  2.0s, 2 tries
extract_payments   failed    |xxxxxx                                  |  0.5s
load_sales         ok        |                  ==========            |  0.9s
load_payments      skipped   |                                        |  needs extract_payments
check_sales        ok        |                           =====        |  0.5s
sales_report       ok        |                               =========|  0.9s
finance_report     skipped   |                                        |  needs extract_payments

critical path: extract_customers 2.0s > load_sales 0.9s > check_sales 0.5s > sales_report 0.9s
```

In the bars, `=` is a task running, `x` a try that failed and `.` the wait before the next try.
A failed task skips everything downstream of it, and the branches that do not need it carry on.

The critical path is the chain that decided how long the run took: the last task to finish, what
it was waiting for, what that was waiting for, and so on back to the start. Making anything off
that chain faster would not have made the run any shorter. If a task had to wait for a free
worker rather than for a task it needs, it says so.

Then fix what broke and repeat only that:

```
$ echo "id,amount" > examples/payments.csv
$ dag-runner rerun examples/daily.toml
   0.0s  start    extract_payments
   0.5s  ok       extract_payments
   0.5s  start    load_payments
   1.1s  ok       load_payments
   1.1s  start    finance_report
   1.8s  ok       finance_report
```

`dag-runner show examples/daily.toml` prints the last run again.

Options:

- `--workers N` on `run` and `rerun` instead of the number in the file.
- `--only TASK` on `run` and `plan` for one task and everything it needs. A `rerun` after it covers
  the same tasks.

The exit code is 0 when every task went through, 1 when one failed or the run was stopped with
Ctrl-C, and 2 when the file is wrong. A wrong file is refused before anything runs, with every
problem listed: a need that is not a task, two tasks with one name, a setting that means nothing,
or tasks that need each other in a circle, which is printed as the circle:

```
dag-runner: these tasks need each other in a circle: a -> c -> b -> a
```

## How it works

- `scheduler.py` decides what to start. It runs nothing and reads no clock: it is told the time
  and what has finished, and answers with what can start now. That is what makes it testable
  without waiting for anything.
- `run.py` starts the commands. One loop owns the scheduler; a thread per running task only waits
  for its process and reports back through a queue.
- Ready tasks start in the order of the file, on the lowest free worker. A task waiting to retry
  gives its worker back while it waits.
- Each run gets a folder next to the pipeline, `.dag-runner/<pipeline>/<run>/`, with `state.json`
  and one log per task, holding its output and its errors. The state is written again on every
  change, to a spare file first and then moved into place, so if the runner is killed part way
  the last good state is what is left. A rerun reads it and treats a task it caught running as
  not done.
- A rerun keeps the tasks that went through last time, unless one of the tasks they need has to
  run again.
- A task's command runs in the folder of the pipeline file, through the shell (`cmd.exe` on
  Windows, `sh` elsewhere), with `DAG_ATTEMPT` set to the number of the try. Each one gets a
  process group of its own, so a timeout or Ctrl-C ends the whole tree the command started, not
  just the shell.

## Limits

- One machine, one run at a time. There is no lock: two runs of the same file at once would both
  write state and the newest folder wins.
- No schedule. It runs when you run it, so cron or Task Scheduler has to start it.
- A rerun does not notice that a command was changed. A task that went through stays kept.
- Commands are shell commands, so the same file may not work on Windows and Linux if a command
  uses something only one of them has.
- Times in the state are seconds from the start of the run, read from the clock in this process.
- Nothing is sent anywhere. Failures are in the output, the logs and the exit code.

## Tests

```
python -m unittest discover -s tests
```

The scheduler is tested on a pretend clock, including 400 random pipelines with random times,
failures and retries, checked for three things: no task starts before everything it needs has
gone through, never more tasks at once than workers, and every task ends in exactly one final
state. The rest start real processes: timeouts that have to end a child of the command too,
Ctrl-C, and a runner killed part way and then picked up by a rerun.

## Licence

MIT
