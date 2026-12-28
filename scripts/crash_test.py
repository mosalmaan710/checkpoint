"""Kill workers in the middle of a task and check that no task is lost.

Run:  python -m scripts.crash_test               (with the reaper)
      python -m scripts.crash_test --no-reaper   (without it, to see the problem)
"""
import argparse
import os
import signal
import time
from multiprocessing import Process

from checkpoint import queue
from checkpoint.db import connect, reset_schema
from checkpoint.reaper import run_reaper


def worker(name: str, lease: float, crash_on: int) -> None:
    """Work until everything is done. If crash_on = 3, die in the middle of the 3rd task."""
    count = 0
    with connect() as conn:
        while queue.unfinished(conn) > 0:
            task = queue.claim_safe(conn, name, lease)
            if task is None:                # nothing pending, but someone is still working
                time.sleep(0.1)
                continue
            task_id, payload, attempt = task
            count += 1
            time.sleep(0.02)                # first half of the work
            if count == crash_on:
                print(f"[{name}] CRASH while holding task {task_id}", flush=True)
                os.kill(os.getpid(), signal.SIGKILL)    # instant death, no cleanup possible
            time.sleep(0.02)                # second half of the work
            queue.complete(conn, task_id, name, attempt)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-reaper", action="store_true", help="do not rescue tasks")
    parser.add_argument("--tasks", type=int, default=50)
    parser.add_argument("--workers", type=int, default=5)
    parser.add_argument("--crashes", type=int, default=2, help="how many workers will crash")
    parser.add_argument("--lease", type=float, default=2.0, help="lease length in seconds")
    args = parser.parse_args()
    if args.crashes >= args.workers:
        parser.error("at least one worker must survive")

    reset_schema()
    with connect() as conn:
        for i in range(args.tasks):
            queue.enqueue(conn, {"n": i})
        conn.commit()

    start = time.time()
    if not args.no_reaper:
        Process(target=run_reaper, args=(0.5,), daemon=True).start()   # daemon = stops when we stop
    procs = [
        Process(target=worker, args=(f"w{i}", args.lease, 3 if i < args.crashes else 0))
        for i in range(args.workers)
    ]
    for p in procs:
        p.start()
    deadline = start + args.lease + 8       # give up if tasks are stuck forever
    for p in procs:
        p.join(max(0, deadline - time.time()))
    for p in procs:
        if p.is_alive():
            p.terminate()
            p.join()
    seconds = time.time() - start

    with connect() as conn:
        done = conn.execute("SELECT count(*) FROM tasks WHERE status = 'done'").fetchone()[0]
        stuck = conn.execute(
            "SELECT id, claimed_by FROM tasks WHERE status <> 'done' ORDER BY id"
        ).fetchall()
        retried = conn.execute("SELECT count(*) FROM tasks WHERE attempts > 1").fetchone()[0]
        accepted = conn.execute("SELECT count(*) FROM processed WHERE accepted").fetchone()[0]

    crashed = sum(p.exitcode == -signal.SIGKILL for p in procs)
    print()
    print(f"reaper      : {'OFF' if args.no_reaper else 'on'}   lease: {args.lease}s   time: {seconds:.1f}s")
    print(f"crashed     : {crashed} of {args.workers} workers")
    print(f"done        : {done} of {args.tasks} tasks")
    print(f"retried     : {retried} tasks needed a second worker")
    print("stuck       : " + (", ".join(f"task {t} (held by dead {w})" for t, w in stuck) or "none"))
    ok = done == accepted == args.tasks
    print("RESULT      : " + ("PASS - no task was lost" if ok else "FAIL - tasks are stuck forever"))


if __name__ == "__main__":
    main()