from datetime import datetime

import pytest

from shopvn.orchestration.deadline import runtime_deadline_missed


def stamp(value):
    return datetime.fromisoformat(value)


@pytest.mark.parametrize(
    "finished,expected",
    [
        (None, True),
        ("2026-11-12T03:05:00+07:00", False),
        ("2026-11-12T03:30:00+07:00", False),
        ("2026-11-12T03:30:01+07:00", True),
    ],
)
def test_runtime_callback_ignores_runs_terminated_before_deadline(finished, expected):
    assert (
        runtime_deadline_missed(stamp(finished) if finished else None, "2026-11-12T03:30:00+07:00")
        is expected
    )
