"""Long jobs (3s) with a short lease (1s). Do they finish?

Run:  python -m scripts.heartbeat_test --no-heartbeat   (jobs never finish)
      python -m scripts.heartbeat_test                  (jobs finish, each started once)
      python -m scripts.heartbeat_test --crash          (one worker dies, still rescued)
      python -m scripts.heartbeat_test --freeze         (one worker freezes, then wakes up late)
"""
import argparse
import os
import signal
import threading
import time
from multiprocessing import Process

from checkpoint import queue
from checkpoint.db import connect, reset_schema
from checkpoint.reaper import run_reaper
from checkpoint.worker import work_one

LEASE = 1.0
JOB_SECONDS = 3.0
TASKS = 4
WORKERS = 3
GIVE_UP = 15


def worker(name: str, mode: str) -> None:
    first = True

    def job(payload, hb) -> None:
        """Pretend to be a slow LLM call: 3 seconds of work in small pieces."""
        nonlocal first
        trouble = first and name == "w0"        # only w0, only in its first job
        first = False
        pieces = int(JOB_SECONDS / 0.1)
        for i in range(pieces):
            if hb is not None and hb.lost:
                print(f"[{name}] lost the lease on job {payload['n']}, stopping early", flush=True)
                return
            time.sleep(0.1)
            if trouble and i == pieces // 2:
                if mode == "crash":
                    print(f"[{name}] CRASH in the middle of job {payload['n']}", flush=True)
                    os.kill(os.getpid(), signal.SIGKILL)
                if mode == "freeze":
                    print(f"[{name}] FREEZE in the middle of job {payload['n']}", flush=True)
                    os.kill(os.getpid(), signal.SIGSTOP)    # stops the whole process, heartbeat too
                    print(f"[{name}] awake again", flush=True)

    with connect() as conn:
        while queue.unfinished(conn) > 0:
            if mode == "no-heartbeat":          # the Day 2 way: claim, work, complete
                task = queue.claim_safe(conn, name, LEASE)
                if task is None:
                    time.sleep(0.1)
                    continue
                task_id, payload, attempt = task
                job(payload, None)
                queue.complete(conn, task_id, name, attempt)
            elif work_one(conn, name, job, LEASE) == "empty":
                time.sleep(0.1)


def main() -> None:
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    for flag in ("no-heartbeat", "crash", "freeze"):
        group.add_argument(f"--{flag}", dest="mode", action="store_const", const=flag)
    mode = parser.parse_args().mode or "normal"

    reset_schema()
    with connect() as conn:
        for i in range(1, TASKS + 1):
            queue.enqueue(conn, {"n": i})
        conn.commit()

    start = time.time()
    Process(target=run_reaper, args=(0.3,), daemon=True).start()
    procs = [Process(target=worker, args=(f"w{i}", mode)) for i in range(WORKERS)]
    for p in procs:
        p.start()
    if mode == "freeze":                        # wake w0 up after 5 seconds
        threading.Timer(5, lambda: os.kill(procs[0].pid, signal.SIGCONT)).start()
    for p in procs:
        p.join(max(0, start + GIVE_UP - time.time()))
    for p in procs:
        if p.is_alive():
            p.kill()
            p.join()
    seconds = time.time() - start

    with connect() as conn:
        done = conn.execute("SELECT count(*) FROM tasks WHERE status = 'done'").fetchone()[0]
        started = conn.execute("SELECT sum(attempts) FROM tasks").fetchone()[0]

    print()
    print(f"mode     : {mode}   job: {JOB_SECONDS}s   lease: {LEASE}s   time: {seconds:.1f}s")
    print(f"done     : {done} of {TASKS} jobs")
    print(f"started  : {started} times")
    print("RESULT   : " + ("PASS - all jobs finished" if done == TASKS else "FAIL - jobs keep losing their lease"))


if __name__ == "__main__":
    main()