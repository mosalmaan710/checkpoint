"""The reaper: a small loop that rescues tasks from dead workers.

Run:  python -m checkpoint.reaper
"""
import time

from checkpoint import queue
from checkpoint.db import connect


def run_reaper(interval: float = 5.0) -> None:
    """Every `interval` seconds, put expired tasks back in the queue. Runs forever."""
    with connect() as conn:
        while True:
            ids = queue.reap_expired(conn)
            if ids:
                print(f"[reaper] lease expired, back to pending: tasks {ids}", flush=True)
            time.sleep(interval)


if __name__ == "__main__":
    print("[reaper] running, press Ctrl+C to stop", flush=True)
    try:
        run_reaper()
    except KeyboardInterrupt:
        print("\n[reaper] stopped")