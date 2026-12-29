"""The journal: saves runs and the result of every finished step in Postgres."""
from psycopg.types.json import Jsonb

from checkpoint import queue


class LeaseLost(Exception):
    """This worker no longer owns the task, so it must stop and write nothing."""


def start_run(conn, workflow: str, input: dict) -> int:
    """Create a run AND its task in one transaction. The caller must commit.

    Both rows are saved or neither is, so a run can never exist without a task.
    """
    row = conn.execute(
        "INSERT INTO runs (workflow, input) VALUES (%s, %s) RETURNING id", (workflow, Jsonb(input))
    ).fetchone()
    queue.enqueue(conn, {"run_id": row[0]})
    return row[0]


def load_run(conn, run_id: int):
    """Returns (workflow, input, status, saved) where saved = {step_no: (name, result)}."""
    workflow, input, status = conn.execute(
        "SELECT workflow, input, status FROM runs WHERE id = %s", (run_id,)
    ).fetchone()
    rows = conn.execute("SELECT step_no, name, result FROM steps WHERE run_id = %s", (run_id,)).fetchall()
    conn.commit()
    return workflow, input, status, {no: (name, result) for no, name, result in rows}


def _check_ticket(conn, task_id: int, attempt: int) -> None:
    """Stop a zombie. Also locks the task row, so the reaper can't take it until we commit."""
    mine = conn.execute(
        "SELECT 1 FROM tasks WHERE id = %s AND status = 'running' AND attempts = %s FOR UPDATE",
        (task_id, attempt),
    ).fetchone()
    if mine is None:
        conn.rollback()
        raise LeaseLost(f"task {task_id}: ticket {attempt} is too old")


def save_step(conn, task_id: int, attempt: int, run_id: int, step_no: int, name: str, result):
    """Write one finished step. Returns the result exactly as it was saved (as JSON)."""
    _check_ticket(conn, task_id, attempt)
    row = conn.execute(
        """
        INSERT INTO steps (run_id, step_no, name, result, attempt)
        VALUES (%s, %s, %s, %s, %s) RETURNING result
        """,
        (run_id, step_no, name, Jsonb(result), attempt),
    ).fetchone()
    conn.commit()
    return row[0]


def finish_run(conn, task_id: int, attempt: int, run_id: int, output) -> None:
    """Mark the whole run as done and save its final result."""
    _check_ticket(conn, task_id, attempt)
    conn.execute("UPDATE runs SET status = 'done', output = %s WHERE id = %s", (Jsonb(output), run_id))
    conn.commit()


def fail_run(conn, task_id: int, attempt: int, run_id: int, error: str) -> None:
    """Mark the run as failed and save the reason, so a human can look at it."""
    _check_ticket(conn, task_id, attempt)
    conn.execute("UPDATE runs SET status = 'failed', error = %s WHERE id = %s", (error, run_id))
    conn.commit()