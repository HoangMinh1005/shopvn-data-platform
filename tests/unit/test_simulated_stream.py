import json
from collections import Counter
from datetime import datetime

import pytest

from shopvn.contracts.simulated_orders import event_id, parse
from shopvn.pipelines.simulated_stream import decode
from shopvn.simulation import channel_events, channel_volumes, weekly_events


def test_simulated_identity_origin_and_payload_digest():
    event = dict(schema_version=1, event_id=event_id("sim-42-0", 3), event_type="order_snapshot",
                 event_at="2026-06-30T00:00:00Z", produced_at="2026-06-30T01:00:00Z", order_id="sim-42-0",
                 version=3, status="completed", data_origin="simulated", source_system="simulator/shopvn",
                 items=[dict(product_id=1, quantity=3, unit_price_vnd=10)])
    value = parse(json.dumps(event))
    assert value["units"] == 3 and value["amount_vnd"] == 30
    assert value["payload_sha256"] == parse(json.dumps(dict(event, produced_at="2026-06-30T02:00:00Z")))["payload_sha256"]
    assert decode(json.dumps(event), "sim-42-0")[0] is None
    assert decode(json.dumps(event), "real-order")[0] == "invalid_order_snapshot"
    with pytest.raises(ValueError, match="identity"):
        parse(json.dumps(dict(event, data_origin="source")))


def test_weekly_scenario_peaks_once_and_keeps_v1_event_contract():
    anchor = datetime.fromisoformat("2026-12-10T12:00:00+07:00")
    events = list(weekly_events(10, anchor, exercise=True))
    assert events == list(weekly_events(10, anchor, exercise=True))
    accepted = {}
    conflicting = set()
    for payload in events:
        event = parse(json.dumps(payload))
        previous = accepted.setdefault(event["event_id"], event)
        if previous["payload_sha256"] != event["payload_sha256"]:
            conflicting.add(event["order_id"])
    daily = Counter(event["event_at"][:10] for event in accepted.values()
                    if event["status"] == "completed" and event["order_id"] not in conflicting)
    assert len(events) == 1895 and len(accepted) == 1893 and len(conflicting) == 1
    assert list(daily.values()) == [60, 72, 68, 209, 82, 74, 65]


def test_channel_scenario_preserves_monthly_total_and_v1_payloads():
    counts = channel_volumes(128_000)
    assert len(counts) == 30 and sum(counts) == 128_000 and min(counts) > 0
    assert counts[6] == max(counts)
    anchor = datetime.fromisoformat("2026-12-09T22:00:00+07:00")
    events = [parse(json.dumps(e)) for e in channel_events(19, anchor, 300)]
    assert len(events) == 900 and len({e["event_id"] for e in events}) == 900
    assert len({e["event_at"][:10] for e in events}) == 30
