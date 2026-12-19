"""A task queue stored in Postgres."""
import time

from psycopg.types.json import Jsonb


def enqueue(conn, payload: dict) -> int:
    """Add a task. Returns its id."""
    row = conn.execute("INSERT INTO tasks (payload) VALUES (%s) RETURNING id", (Jsonb(payload),)).fetchone()
    return row[0]


def claim_safe(conn, worker: str):
    """Take the next pending task. Two workers can NEVER get the same one.

    FOR UPDATE locks the row we pick; SKIP LOCKED makes other workers skip
    rows that are already locked instead of waiting. The SELECT and the UPDATE
    happen in ONE statement, so there is no gap for another worker to sneak in.
    """
    row = conn.execute(
        """
        UPDATE tasks SET status = 'running', claimed_by = %s
        WHERE id = (
            SELECT id FROM tasks
            WHERE status = 'pending'
            ORDER BY id
            FOR UPDATE SKIP LOCKED
            LIMIT 1
        )
        RETURNING id, payload
        """,
        (worker,),
    ).fetchone()
    conn.commit()
    return row                      # None when the queue is empty


def claim_unsafe(conn, worker: str):
    """WRONG ON PURPOSE: look first, take later. Two workers can grab the same task."""
    row = conn.execute(
        "SELECT id, payload FROM tasks WHERE status = 'pending' ORDER BY id LIMIT 1"
    ).fetchone()
    if row is None:
        conn.commit()
        return None
    time.sleep(0.01)                # a tiny gap (like a slow network) makes the bug easy to see
    conn.execute("UPDATE tasks SET status = 'running', claimed_by = %s WHERE id = %s", (worker, row[0]))
    conn.commit()
    return row


def complete(conn, task_id: int, worker: str) -> None:
    """Record that the work was done, and mark the task done."""
    conn.execute("INSERT INTO processed (task_id, worker) VALUES (%s, %s)", (task_id, worker))
    conn.execute("UPDATE tasks SET status = 'done' WHERE id = %s", (task_id,))
    conn.commit()