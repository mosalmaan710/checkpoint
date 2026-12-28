"""A task queue stored in Postgres, with leases and heartbeats."""
import time

from psycopg.types.json import Jsonb

LEASE_SECONDS = 30


def enqueue(conn, payload: dict) -> int:
    """Add a task. Returns its id. The caller must commit."""
    row = conn.execute("INSERT INTO tasks (payload) VALUES (%s) RETURNING id", (Jsonb(payload),)).fetchone()
    return row[0]


def claim_safe(conn, worker: str, lease_seconds: float = LEASE_SECONDS):
    """Borrow the next pending task for lease_seconds. Returns (id, payload, attempt) or None.

    Same SKIP LOCKED claim as Day 1, plus two things:
      lease_expires_at = the deadline. After it, the reaper may give the task to someone else.
      attempts + 1     = a ticket number. Every claim gets a new one, so an old worker
                         holding an old ticket can be recognised and refused.
    The time comes from Postgres now(), so all workers share ONE clock.
    """
    row = conn.execute(
        """
        UPDATE tasks
        SET status = 'running',
            claimed_by = %s,
            lease_expires_at = now() + make_interval(secs => %s),
            attempts = attempts + 1
        WHERE id = (
            SELECT id FROM tasks
            WHERE status = 'pending'
            ORDER BY id
            FOR UPDATE SKIP LOCKED
            LIMIT 1
        )
        RETURNING id, payload, attempts
        """,
        (worker, lease_seconds),
    ).fetchone()
    conn.commit()
    return row                      # None when nothing is pending


def claim_unsafe(conn, worker: str, lease_seconds: float = LEASE_SECONDS):
    """WRONG ON PURPOSE (Day 1): look first, take later. Two workers can grab the same task."""
    row = conn.execute(
        "SELECT id FROM tasks WHERE status = 'pending' ORDER BY id LIMIT 1"
    ).fetchone()
    if row is None:
        conn.commit()
        return None
    time.sleep(0.01)                # a tiny gap (like a slow network) makes the bug easy to see
    row = conn.execute(
        """
        UPDATE tasks
        SET status = 'running',
            claimed_by = %s,
            lease_expires_at = now() + make_interval(secs => %s),
            attempts = attempts + 1
        WHERE id = %s
        RETURNING id, payload, attempts
        """,
        (worker, lease_seconds, row[0]),
    ).fetchone()
    conn.commit()
    return row


def complete(conn, task_id: int, worker: str, attempt: int) -> bool:
    """Try to mark the task done. Returns True if accepted, False if this worker was too late.

    The UPDATE matches only if our ticket (attempt) is still the newest one.
    If the reaper took the task back, it matches 0 rows and our result is refused.
    """
    cur = conn.execute(
        """
        UPDATE tasks SET status = 'done', lease_expires_at = NULL
        WHERE id = %s AND status = 'running' AND attempts = %s
        """,
        (task_id, attempt),
    )
    accepted = cur.rowcount == 1
    conn.execute(
        "INSERT INTO processed (task_id, worker, attempt, accepted) VALUES (%s, %s, %s, %s)",
        (task_id, worker, attempt, accepted),
    )
    conn.commit()
    return accepted


def extend_lease(conn, task_id: int, attempt: int, lease_seconds: float = LEASE_SECONDS) -> bool:
    """Heartbeat: "I am still alive, move my deadline forward".

    Returns False if the task is no longer ours (our ticket is old, or it was put back).
    """
    cur = conn.execute(
        """
        UPDATE tasks SET lease_expires_at = now() + make_interval(secs => %s)
        WHERE id = %s AND status = 'running' AND attempts = %s
        """,
        (lease_seconds, task_id, attempt),
    )
    conn.commit()
    return cur.rowcount == 1


def reap_expired(conn) -> list[int]:
    """Put every task whose lease has run out back to pending. Returns their ids."""
    rows = conn.execute(
        """
        UPDATE tasks
        SET status = 'pending', claimed_by = NULL, lease_expires_at = NULL
        WHERE status = 'running' AND lease_expires_at < now()
        RETURNING id
        """
    ).fetchall()
    conn.commit()
    return sorted(r[0] for r in rows)


def unfinished(conn) -> int:
    """How many tasks are not done yet."""
    n = conn.execute("SELECT count(*) FROM tasks WHERE status <> 'done'").fetchone()[0]
    conn.commit()
    return n