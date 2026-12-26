"""Aware clocks for observations; never infer a timezone for source TIMESTAMP_NTZ."""

from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo


def scheduled_business_day(clock):
    """Planned business date: D-1 in Vietnam. The demo source holds June 2026 only, so a planned run
    in December 2026 maps its D-1 onto the June day with the same day of month; the June calendar then runs daily."""
    day = utc_instant(clock).astimezone(ZoneInfo("Asia/Ho_Chi_Minh")).date() - timedelta(days=1)
    if (day.year, day.month) == (2026, 12):
        day = date(2026, 6, day.day)
    return day.isoformat()


def utc_instant(value):
    value = (
        datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
    )
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("Observation timestamp must include a timezone")
    # Airflow supplies Pendulum DateTime, whose arithmetic with stdlib ZoneInfo
    # can differ from datetime. Normalize to a native datetime before arithmetic.
    return datetime.fromtimestamp(value.timestamp(), timezone.utc)
