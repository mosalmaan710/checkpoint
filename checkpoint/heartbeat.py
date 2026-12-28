"""A background thread that keeps renewing a lease while the real work runs."""
import threading
import time

import psycopg

from checkpoint import queue
from checkpoint.db import connect


class Heartbeat:
    """Use it around the work:

        with Heartbeat(task_id, attempt, lease_seconds) as hb:
            ... long work ...      # check hb.lost now and then

    hb.lost becomes True when the task is no longer ours.
    """

    def __init__(self, task_id: int, attempt: int, lease_seconds: float) -> None:
        self.task_id = task_id
        self.attempt = attempt
        self.lease_seconds = lease_seconds
        self.interval = lease_seconds / 3       # one failed beat is not a disaster
        self._stop = threading.Event()
        self._lost = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    @property
    def lost(self) -> bool:
        return self._lost.is_set()

    def __enter__(self) -> "Heartbeat":
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()                        # wakes the thread up at once
        self._thread.join()

    def _run(self) -> None:
        conn = None                             # our OWN connection, not the worker's
        last_ok = time.monotonic()
        while not self._stop.wait(self.interval):   # sleep, but stop early if asked
            try:
                if conn is None:
                    conn = connect()
                if not queue.extend_lease(conn, self.task_id, self.attempt, self.lease_seconds):
                    self._lost.set()            # someone else has the task now
                    break
                last_ok = time.monotonic()
            except psycopg.Error:               # database problem: reconnect on the next beat
                if conn is not None:
                    conn.close()
                    conn = None
                if time.monotonic() - last_ok > self.lease_seconds:
                    self._lost.set()            # too long without a beat: assume it is lost
                    break
        if conn is not None:
            conn.close()