"""The engine: runs a workflow step by step and skips the steps that are already saved."""
from checkpoint import journal, queue
from checkpoint.journal import LeaseLost
from checkpoint.worker import work_one

WORKFLOWS = {}                      # name -> function


def workflow(name: str):
    """Put @workflow("report") above a function to register it."""
    def register(fn):
        WORKFLOWS[name] = fn
        return fn
    return register


class Context:
    """Given to every workflow. Wrap each piece of real work in ctx.step(...)."""

    def __init__(self, conn, run_id: int, hb, saved: dict) -> None:
        self.conn = conn
        self.run_id = run_id
        self.hb = hb                # has task_id, attempt (our ticket) and lost
        self.saved = saved          # {step_no: result} from earlier attempts
        self.step_no = 0

    def step(self, name: str, fn, *args):
        """Run fn(*args) and save its result, or return the saved result if we have one."""
        self.step_no += 1
        if self.step_no in self.saved:
            print(f"  run {self.run_id} step {self.step_no} {name}: SKIP (already saved)", flush=True)
            return self.saved[self.step_no]

        if self.hb.lost:
            raise LeaseLost(f"run {self.run_id}: lost before step {name}")
        print(f"  run {self.run_id} step {self.step_no} {name}: RUN", flush=True)
        result = fn(*args)          # the real work. No transaction is open here
        return journal.save_step(
            self.conn, self.hb.task_id, self.hb.attempt, self.run_id, self.step_no, name, result
        )


def execute_run(conn, run_id: int, hb) -> None:
    """Load what is saved, then call the workflow from the top."""
    name, input, status, saved = journal.load_run(conn, run_id)
    if status == "done":            # crashed after finishing the run but before completing the task
        return
    ctx = Context(conn, run_id, hb, saved)
    output = WORKFLOWS[name](ctx, input)
    journal.finish_run(conn, hb.task_id, hb.attempt, run_id, output)


def run_one(conn, worker: str, lease_seconds: float = queue.LEASE_SECONDS) -> str:
    """Claim one run and execute it. Returns "empty", "done" or "lost"."""
    try:
        return work_one(
            conn, worker, lambda payload, hb: execute_run(conn, payload["run_id"], hb), lease_seconds
        )
    except LeaseLost:
        return "lost"