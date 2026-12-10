"""Timezone-aware wall-clock SLA independent of scheduler liveness."""

from datetime import datetime, time
from zoneinfo import ZoneInfo

VN = ZoneInfo("Asia/Ho_Chi_Minh")


def runtime_deadline_missed(finished_at, deadline_time):
    """Late callback delivery must not report a short, already terminated run as long-running."""
    if finished_at is None:
        return True
    if isinstance(deadline_time, str):
        deadline_time = datetime.fromisoformat(deadline_time.replace("Z", "+00:00"))
    return finished_at > deadline_time


def deadline_missed(
    now: datetime, enabled_from, successful_scheduled_finish: datetime | None
) -> bool:
    local = now.astimezone(VN)
    if local.date() < enabled_from or local.timetz().replace(tzinfo=None) < time(8):
        return False
    if successful_scheduled_finish is None:
        return True
    completed = successful_scheduled_finish.astimezone(VN)
    return completed.date() != local.date() or completed.time() >= time(8)


def deadline_status(now, enabled_from, finished):
    """A failed or manual publication must never be supplied as scheduled success."""
    local = now.astimezone(VN)
    if local.date() < enabled_from:
        return "unavailable"
    if finished is not None:
        completed = finished.astimezone(VN)
        if completed.date() == local.date() and completed.time() < time(8) and completed <= local:
            return "met"
    return "missed" if deadline_missed(now, enabled_from, None) else "pending"
