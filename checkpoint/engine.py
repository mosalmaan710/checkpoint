"""The engine: runs a workflow step by step and skips the steps that are already saved."""
import random
import time

from checkpoint import journal, queue
from checkpoint.journal import LeaseLost
from checkpoint.worker import work_one

WORKFLOWS = {}                      # name -> function


class ReplayError(Exception):
    """The workflow took a different path than the one saved in the journal."""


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
        self.saved = saved          # {step_no: (name, result)} from earlier attempts
        self.step_no = 0

    def step(self, name: str, fn, *args):
        """Run fn(*args) and save its result, or return the saved result if we have one."""
        self.step_no += 1
        if self.step_no in self.saved:
            saved_name, result = self.saved[self.step_no]
            self._check_name(saved_name, name)
            print(f"  run {self.run_id} step {self.step_no} {name}: SKIP (already saved)", flush=True)
            return result

        if self.hb.lost:
            raise LeaseLost(f"run {self.run_id}: lost before step {name}")
        print(f"  run {self.run_id} step {self.step_no} {name}: RUN", flush=True)
        result = fn(*args)          # the real work. No transaction is open here
        return journal.save_step(
            self.conn, self.hb.task_id, self.hb.attempt, self.run_id, self.step_no, name, result
        )

    def now(self) -> float:
        """The time, saved in the journal. Use this instead of time.time() in a workflow."""
        return self.step("now", time.time)

    def random(self) -> float:
        """A random number, saved in the journal. Use this instead of random.random()."""
        return self.step("random", random.random)

    def _check_name(self, saved_name: str, name: str) -> None:
        """The journal says what step this was last time. It must be the same now."""
        if saved_name != name:
            raise ReplayError(f"step {self.step_no} was '{saved_name}' before, but is '{name}' now")

    def check_end(self) -> None:
        """The workflow ended. Did it use every saved step?"""
        if self.saved and self.step_no < max(self.saved):
            raise ReplayError(f"{max(self.saved)} steps are saved, but the workflow ended after {self.step_no}")


def execute_run(conn, run_id: int, hb) -> None:
    """Load what is saved, then call the workflow from the top."""
    name, input, status, saved = journal.load_run(conn, run_id)
    if status != "running":         # crashed after ending the run but before completing the task
        return
    ctx = Context(conn, run_id, hb, saved)
    try:
        output = WORKFLOWS[name](ctx, input)
        ctx.check_end()
    except ReplayError as error:    # trying again would give the same error, so stop here
        print(f"  run {run_id} FAILED: {error}", flush=True)
        journal.fail_run(conn, hb.task_id, hb.attempt, run_id, str(error))
        return
    journal.finish_run(conn, hb.task_id, hb.attempt, run_id, output)


def run_one(conn, worker: str, lease_seconds: float = queue.LEASE_SECONDS) -> str:
    """Claim one run and execute it. Returns "empty", "done" (the run ended) or "lost"."""
    try:
        return work_one(
            conn, worker, lambda payload, hb: execute_run(conn, payload["run_id"], hb), lease_seconds
        )
    except LeaseLost:
        return "lost"