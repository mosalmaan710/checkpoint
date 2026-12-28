"""What a worker does with ONE task: claim it, do it with a heartbeat, complete it."""
from checkpoint import queue
from checkpoint.heartbeat import Heartbeat


def work_one(conn, name: str, handler, lease_seconds: float = queue.LEASE_SECONDS) -> str:
    """Returns "empty" (nothing to do), "done", or "lost" (another worker has the task now).

    handler(payload, hb) does the real work. Long handlers should check hb.lost and stop early.
    """
    task = queue.claim_safe(conn, name, lease_seconds)
    if task is None:
        return "empty"
    task_id, payload, attempt = task

    with Heartbeat(task_id, attempt, lease_seconds) as hb:
        handler(payload, hb)

    if hb.lost:
        return "lost"
    accepted = queue.complete(conn, task_id, name, attempt)     # still checks the ticket
    return "done" if accepted else "lost"