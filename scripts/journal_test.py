"""Kill a worker in the middle of a workflow. Are the finished steps repeated?

Run:  python -m scripts.journal_test --no-journal          (starts again from step 1)
      python -m scripts.journal_test                       (continues from step 3)
      python -m scripts.journal_test --runs 20 --crashes 3 (many runs, 3 dead workers)
      python -m scripts.journal_test --zombie              (a late worker tries to save a step)
"""
import argparse
import os
import signal
import time
from multiprocessing import Process

from checkpoint import journal, queue
from checkpoint.db import connect, reset_schema
from checkpoint.engine import run_one, workflow
from checkpoint.reaper import run_reaper

LEASE = 1.0
STEPS = ["search", "read", "summarize", "email"]


def paid_call(run_id: int, step: str, answer, crash: bool = False):
    """Pretend to be a slow, paid LLM call. Every call is counted in the paid_calls table."""
    with connect() as conn:
        conn.execute("INSERT INTO paid_calls (run_id, step) VALUES (%s, %s)", (run_id, step))
        conn.commit()
    time.sleep(0.2)
    if crash:
        print(f"  run {run_id} CRASH in the middle of {step}", flush=True)
        os.kill(os.getpid(), signal.SIGKILL)
    return answer


@workflow("report")
def report(ctx, input):
    """The normal way: every piece of work is inside ctx.step."""
    crash = input["crash"] and ctx.hb.attempt == 1      # die only the first time
    links = ctx.step("search", paid_call, ctx.run_id, "search", ["a.com", "b.com"])
    pages = ctx.step("read", paid_call, ctx.run_id, "read", {"pages": len(links)})
    text = ctx.step("summarize", paid_call, ctx.run_id, "summarize", f"summary of {pages['pages']} pages", crash)
    ctx.step("email", paid_call, ctx.run_id, "email", "sent")
    return text


@workflow("report-no-journal")
def report_no_journal(ctx, input):
    """The same work without ctx.step: nothing is saved."""
    crash = input["crash"] and ctx.hb.attempt == 1
    for step in STEPS:
        print(f"  run {ctx.run_id} {step}: RUN", flush=True)
        paid_call(ctx.run_id, step, "ok", crash and step == "summarize")
    return "summary of 2 pages"


def worker(name: str) -> None:
    with connect() as conn:
        while queue.unfinished(conn) > 0:
            if run_one(conn, name, LEASE) == "empty":
                time.sleep(0.1)


def zombie_test() -> None:
    reset_schema()
    with connect() as a, connect() as b:
        run_id = journal.start_run(a, "report", {"crash": False})
        a.commit()
        task_id, _, ticket_a = queue.claim_safe(a, "A", 1)
        print(f"1. A claims run {run_id} with ticket {ticket_a}, then freezes")
        time.sleep(1.5)
        queue.reap_expired(b)
        task_id, _, ticket_b = queue.claim_safe(b, "B", 30)
        print(f"2. lease expired, B claims it with ticket {ticket_b}")
        try:
            journal.save_step(a, task_id, ticket_a, run_id, 1, "search", "OLD result from A")
            refused = False
        except journal.LeaseLost as error:
            refused = True
            print(f"3. A wakes up and tries to save step 1 -> refused ({error})")
        saved = journal.save_step(b, task_id, ticket_b, run_id, 1, "search", "result from B")
        print(f"4. B saves step 1 -> {saved!r}")
    print("RESULT  : " + ("PASS - the zombie wrote nothing" if refused else "FAIL"))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-journal", action="store_true")
    parser.add_argument("--zombie", action="store_true")
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--crashes", type=int, default=1, help="how many runs lose their worker")
    args = parser.parse_args()
    if args.zombie:
        return zombie_test()

    reset_schema()
    with connect() as conn:
        conn.execute("DROP TABLE IF EXISTS paid_calls")
        conn.execute("CREATE TABLE paid_calls (run_id BIGINT, step TEXT)")
        name = "report-no-journal" if args.no_journal else "report"
        for i in range(args.runs):
            journal.start_run(conn, name, {"crash": i < args.crashes})
        conn.commit()

    start = time.time()
    Process(target=run_reaper, args=(0.3,), daemon=True).start()
    procs = [Process(target=worker, args=(f"w{i}",)) for i in range(args.crashes + 2)]
    for p in procs:
        p.start()
    for p in procs:
        p.join(60)
    seconds = time.time() - start

    with connect() as conn:
        done = conn.execute("SELECT count(*) FROM runs WHERE status = 'done'").fetchone()[0]
        saved = conn.execute("SELECT count(*) FROM steps").fetchone()[0]
        calls = conn.execute("SELECT count(*) FROM paid_calls").fetchone()[0]
        conn.execute("DROP TABLE paid_calls")
        conn.commit()

    needed = args.runs * len(STEPS)
    print()
    print(f"journal    : {'OFF' if args.no_journal else 'on'}   time: {seconds:.1f}s")
    print(f"runs done  : {done} of {args.runs}   (crashed workers: {args.crashes})")
    print(f"steps saved: {saved}")
    print(f"paid calls : {calls}   (needed {needed}, wasted {calls - needed})")
    if args.no_journal:
        print("RESULT     : finished, but the finished steps were paid for again")
    else:
        # only the step that was running during a crash may be repeated
        ok = done == args.runs and saved == needed and calls == needed + args.crashes
        print("RESULT     : " + ("PASS - no finished step was repeated" if ok else "FAIL"))


if __name__ == "__main__":
    main()