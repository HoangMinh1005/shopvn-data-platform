from datetime import datetime, timezone

from shopvn.common.time import scheduled_business_day


def test_december_planned_run_maps_real_d_minus_1_onto_june_calendar():
    # Planned 24/12 03:00 VN = 23/12 20:00 UTC; D-1 in Vietnam is 23/12 -> June 23.
    assert scheduled_business_day(datetime(2026, 12, 23, 20, 0, tzinfo=timezone.utc)) == "2026-06-23"


def test_planned_run_in_november_keeps_real_date():
    # Planned 01/12 03:00 VN = 30/11 20:00 UTC; D-1 is 30/11, not December, so it is kept.
    assert scheduled_business_day(datetime(2026, 11, 30, 20, 0, tzinfo=timezone.utc)) == "2026-11-30"


def test_june_planned_run_is_unchanged():
    # Planned 25/06 03:00 VN = 24/06 20:00 UTC; D-1 is 24/06.
    assert scheduled_business_day(datetime(2026, 6, 24, 20, 0, tzinfo=timezone.utc)) == "2026-06-24"
