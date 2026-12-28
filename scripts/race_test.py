"""Start several workers at the same time and check every task runs exactly once.

Run:  python -m scripts.race_test            (safe claim)
      python -m scripts.race_test --unsafe   (the broken claim, to see the bug)
"""
import argparse
import time
from multiprocessing import Process

from checkpoint import queue
from checkpoint.db import connect, reset_schema


def worker(name: str, unsafe: bool) -> None:
    claim = queue.claim_unsafe if unsafe else queue.claim_safe
    with connect() as conn:
        while (task := claim(conn, name)) is not None:
            task_id, payload, attempt = task
            time.sleep(0.005)               # pretend to do some work
            queue.complete(conn, task_id, name, attempt)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--unsafe", action="store_true", help="use the broken claim")
    parser.add_argument("--tasks", type=int, default=200)
    parser.add_argument("--workers", type=int, default=5)
    args = parser.parse_args()

    reset_schema()
    with connect() as conn:
        for i in range(args.tasks):
            queue.enqueue(conn, {"n": i})
        conn.commit()

    start = time.time()
    procs = [Process(target=worker, args=(f"w{i}", args.unsafe)) for i in range(args.workers)]
    for p in procs:
        p.start()
    for p in procs:
        p.join()
    seconds = time.time() - start

    with connect() as conn:
        runs = conn.execute("SELECT count(*) FROM processed").fetchone()[0]
        unique = conn.execute("SELECT count(DISTINCT task_id) FROM processed").fetchone()[0]
        dupes = conn.execute(
            "SELECT count(*) FROM (SELECT task_id FROM processed GROUP BY task_id HAVING count(*) > 1) d"
        ).fetchone()[0]
        per_worker = conn.execute(
            "SELECT worker, count(*) FROM processed GROUP BY worker ORDER BY worker"
        ).fetchall()

    print(f"mode        : {'UNSAFE' if args.unsafe else 'safe'}")
    print(f"tasks       : {args.tasks}   workers: {args.workers}   time: {seconds:.1f}s")
    print(f"work done   : {runs} times for {unique} different tasks")
    print(f"duplicates  : {dupes} tasks were processed more than once")
    print("per worker  : " + ", ".join(f"{w}={n}" for w, n in per_worker))
    print("RESULT      : " + ("PASS - every task ran exactly once" if runs == args.tasks == unique
                              else "FAIL - some tasks ran twice or were missed"))


if __name__ == "__main__":
    main()