from datetime import date, datetime, timezone

import pytest

from shopvn.orchestration.deadline import deadline_status
from shopvn.portal import dataset


@pytest.mark.parametrize("params", [
    {"start": ["2026-06-30'"], "end": ["2026-06-30"]}, {"channel": ["unlisted"]},
    {"page": ["1", "2"]}, {"sql": ["SELECT *"]}, {"page": ["0"]}, {"carrier": ["ghn"]},
    {"start": ["2026-07-01"], "end": ["2026-06-30"]}, {"start": ["2026-06-01"]},
])
def test_portal_rejects_invalid_filters_before_query(params):
    with pytest.raises(ValueError):
        dataset("finance", params, lambda _: pytest.fail("Invalid filters reached Trino"))


def test_inventory_requires_single_observation_day():
    with pytest.raises(ValueError, match="một ngày"):
        dataset("inventory", {"start": ["2026-06-01"], "end": ["2026-06-02"]},
                lambda _: pytest.fail("Inventory must not combine days"))


def test_finance_keeps_amounts_separate_and_applies_same_scope():
    seen = []

    def execute(sql):
        seen.append(sql)
        if "sum(direct_net" in sql:
            return [[None, "0.00", 0, "verified"]]
        return []

    result = dataset("finance", {"start": ["2026-06-01"], "end": ["2026-06-30"],
                                 "channel": ["shopee"], "page": ["3"]}, execute)
    assert all("channel='shopee'" in sql and "report_type='sales'" in sql for sql in seen)
    assert "OFFSET 50 LIMIT 26" in seen[0]
    assert dict(result["summary"])["FIN02 Direct"] is None
    assert dict(result["summary"])["FIN05 Marketplace"] == "0.00"


def test_sla_boundary_and_no_scheduled_success():
    go_live = date(2026, 6, 1)
    before = datetime(2026, 6, 8, 0, 59, tzinfo=timezone.utc)
    deadline = datetime(2026, 6, 8, 1, tzinfo=timezone.utc)
    assert deadline_status(before, go_live, None) == "pending"
    assert deadline_status(deadline, go_live, None) == "missed"
    assert deadline_status(deadline, go_live, before) == "met"
    assert deadline_status(deadline, go_live, deadline) == "missed"
    assert deadline_status(before, go_live, deadline) == "pending"


def test_logistics_carrier_limits_dataset_and_summary():
    statements = []

    def execute(sql):
        statements.append(sql)
        return [[None] * 10] if "sum(orders)" in sql else []

    result = dataset("logistics", {"start": ["2026-06-07"], "end": ["2026-06-07"],
                                    "carrier": ["ghn"], "channel": ["direct_web"]}, execute)
    assert result["carrier"] == "ghn"
    assert len(statements) == 3 and all("carrier='ghn'" in sql and "channel='web'" in sql for sql in statements)
