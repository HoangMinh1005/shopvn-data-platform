import json

import pytest

from shopvn.contracts.simulated_orders import event_id, parse
from shopvn.pipelines.simulated_stream import decode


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
