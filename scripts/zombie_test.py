"""A slow worker comes back AFTER its lease expired. Its late result must be refused.

Run:  python -m scripts.zombie_test
"""
import time

from checkpoint import queue
from checkpoint.db import connect, reset_schema


def main() -> None:
    reset_schema()
    with connect() as a, connect() as b:        # two workers = two connections
        queue.enqueue(a, {"job": "send email"})
        a.commit()

        task_id, _, ticket_a = queue.claim_safe(a, "A", lease_seconds=1)
        print(f"1. A claims task {task_id}, ticket {ticket_a}, lease 1s")

        print("2. A freezes for 1.5s (it is slow, NOT dead)")
        time.sleep(1.5)

        print(f"3. reaper puts back tasks {queue.reap_expired(b)}")

        task_id, _, ticket_b = queue.claim_safe(b, "B", lease_seconds=30)
        print(f"4. B claims task {task_id}, ticket {ticket_b}")

        late = queue.complete(a, task_id, "A", ticket_a)
        print(f"5. A wakes up and says 'done' with ticket {ticket_a} -> accepted = {late}")

        good = queue.complete(b, task_id, "B", ticket_b)
        print(f"6. B says 'done' with ticket {ticket_b} -> accepted = {good}")

    print("RESULT: " + ("PASS - the zombie was refused" if good and not late else "FAIL"))


if __name__ == "__main__":
    main()