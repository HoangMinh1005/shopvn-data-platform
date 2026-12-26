"""Runtime deadline for DAG runs (callback check). The 08:00 SLA has been removed."""

from datetime import datetime


def runtime_deadline_missed(finished_at, deadline_time):
    """Late callback delivery must not report a short, already terminated run as long-running."""
    if finished_at is None:
        return True
    if isinstance(deadline_time, str):
        deadline_time = datetime.fromisoformat(deadline_time.replace("Z", "+00:00"))
    return finished_at > deadline_time

