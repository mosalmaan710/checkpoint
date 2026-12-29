"""What if a workflow takes a different path when it is replayed?

Run:  python -m scripts.determinism_test swap-old     (Day 4 engine: wrong data, no error)
      python -m scripts.determinism_test swap         (Day 5 engine: caught)
      python -m scripts.determinism_test random-bad   (random.random() in a workflow)
      python -m scripts.determinism_test random-good  (ctx.random() in a workflow)
"""
import argparse
import contextlib
import io
import random

from checkpoint import journal, queue
from checkpoint.db import connect, reset_schema
from checkpoint.engine import WORKFLOWS, Context, run_one, workflow

RUNS = 20


class Crash(Exception):
    """A pretend crash. (Real kills are tested in journal_test. Here we only need the replay.)"""


def crash_first_time(ctx) -> None:
    if ctx.hb.attempt == 1:
        raise Crash


# ---------- 1. the code changes while a run is in the middle ----------

@workflow("bill")
def bill(ctx, input):
    name = ctx.step("get name", lambda: "Asha")
    price = ctx.step("get price", lambda: 500)
    crash_first_time(ctx)
    return ctx.step("write email", lambda: f"Dear {name}, please pay {price} rupees")


def bill_new_code(ctx, input):
    """The same workflow after a developer swapped the first two steps."""
    price = ctx.step("get price", lambda: 500)
    name = ctx.step("get name", lambda: "Asha")
    return ctx.step("write email", lambda: f"Dear {name}, please pay {price} rupees")


# ---------- 2. the workflow itself uses random ----------

@workflow("random-bad")
def random_bad(ctx, input):
    channel = "email" if random.random() < 0.5 else "sms"       # WRONG: a new number on every replay
    ctx.step(f"send {channel}", lambda: "sent")
    crash_first_time(ctx)
    return ctx.step("write log", lambda: f"sent by {channel}")


@workflow("random-good")
def random_good(ctx, input):
    channel = "email" if ctx.random() < 0.5 else "sms"          # RIGHT: the number is in the journal
    ctx.step(f"send {channel}", lambda: "sent")
    crash_first_time(ctx)
    return ctx.step("write log", lambda: f"sent by {channel}")


def run_crash_rerun(conn, name: str, between=None):
    """Start a run, let it crash, then run it again. Returns (status, output, error)."""
    run_id = journal.start_run(conn, name, {})
    conn.commit()
    try:
        run_one(conn, "w1")
    except Crash:
        print(f"  run {run_id} CRASH", flush=True)
    conn.execute("UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE status = 'running'")
    conn.commit()
    queue.reap_expired(conn)        # the reaper puts it back
    if between:
        between()
    run_one(conn, "w2")
    row = conn.execute("SELECT status, output, error FROM runs WHERE id = %s", (run_id,)).fetchone()
    conn.commit()
    return row


def swap_test(old_engine: bool) -> None:
    if old_engine:                  # switch today's check off, to see how Day 4 behaved
        Context._check_name = lambda self, saved_name, name: None

    def deploy_new_code():
        print("  ... a developer swaps steps 1 and 2 and deploys ...", flush=True)
        WORKFLOWS["bill"] = bill_new_code

    with connect() as conn:
        status, output, error = run_crash_rerun(conn, "bill", deploy_new_code)
    print()
    print(f"status : {status}")
    print(f"output : {output}")
    print(f"error  : {error}")
    if old_engine:
        print("RESULT : WRONG DATA - and nobody was told")
    else:
        print("RESULT : " + ("PASS - the change was caught" if status == "failed" else "FAIL"))


def random_test(name: str) -> None:
    done = failed = 0
    example = None
    with connect() as conn:
        for _ in range(RUNS):
            with contextlib.redirect_stdout(io.StringIO()):     # hide the step lines
                status, _, error = run_crash_rerun(conn, name)
            done += status == "done"
            failed += status == "failed"
            example = example or error
    print(f"workflow : {name}")
    print(f"done     : {done} of {RUNS}")
    print(f"failed   : {failed} of {RUNS}")
    if example:
        print(f"example  : {example}")
    print("RESULT   : " + ("PASS - every replay took the same path" if done == RUNS
                           else "some replays took a different path (caught)"))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("test", choices=["swap-old", "swap", "random-bad", "random-good"])
    test = parser.parse_args().test
    reset_schema()
    if test.startswith("swap"):
        swap_test(old_engine=test == "swap-old")
    else:
        random_test(test)


if __name__ == "__main__":
    main()