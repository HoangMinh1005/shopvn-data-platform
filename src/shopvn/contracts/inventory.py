"""Inventory capture rules (BR32 v1.2, 2026-12-21): current stock stamped with its observation time.

There is no start-date gate and no reconstructed history. A capture can be labelled as an end-of-day
snapshot only inside the EOD window of that day, so a late or replayed capture cannot pass as EOD.
"""

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from shopvn.common.time import utc_instant

VN = ZoneInfo("Asia/Ho_Chi_Minh")
POLICY_VERSION = "INV-CUTOFF-v1"


@dataclass(frozen=True)
class InventoryPolicy:
    window_seconds: int = 60

    def classify(self, observed_at, *, mode="current", business_date=None):
        instant = utc_instant(observed_at)
        local = instant.astimezone(VN)
        if mode not in {"current", "eod"}:
            raise ValueError("Unknown inventory capture mode")
        day = date.fromisoformat(business_date) if isinstance(business_date, str) else business_date
        day = day or (local.date() - timedelta(days=1) if mode == "eod" else local.date())
        if mode == "current" and day != local.date():
            raise ValueError("Current stock cannot be relabelled as a different business day")
        cutoff = datetime.combine(day + timedelta(days=1), time.min, VN)
        lag = (instant - cutoff).total_seconds()
        eligible = mode == "eod" and 0 <= lag < self.window_seconds
        return {
            "policy_version": POLICY_VERSION,
            "mode": mode,
            "business_date": day.isoformat(),
            "observed_at_utc": instant.isoformat(),
            "cutoff_at": cutoff.isoformat(),
            "capture_lag_seconds": lag if mode == "eod" else None,
            "window_seconds": self.window_seconds,
            "eod_eligible": eligible,
            "snapshot_method": "observed_eod_cutoff_window" if eligible else "current_observed",
        }


def eod_publication_missing(now, last_eod_day):
    """True when yesterday's EOD snapshot is absent after 00:10 Vietnam time."""
    local = utc_instant(now).astimezone(VN)
    expected = local.date() - timedelta(days=1)
    if local.time() < time(0, 10):
        return False
    return last_eod_day != expected
