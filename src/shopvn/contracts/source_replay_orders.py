"""Replay of real source orders as one snapshot per order (status as recorded in the source).

The source keeps only the current status, so each order is replayed once at its created_at.
Kept apart from the simulator contract: data_origin is source_replay and counts never merge into batch marts.
"""

import hashlib
import json
import re
from datetime import datetime

ORDER = re.compile(r"ORD-[0-9]{8}-[0-9]{5,8}")
STATUS = frozenset({"confirmed", "shipping", "delivered", "returned", "cancelled"})
DONE = "delivered"
ORIGIN = "source_replay"
SOURCE_SYSTEM = "postgres/shopvn"
FIELDS = {"schema_version", "event_id", "event_type", "event_at", "produced_at", "order_id",
          "version", "status", "data_origin", "source_system", "items"}


def event_id(order_id, version):
    return hashlib.sha256(f"shopvn-source-replay:{order_id}:{version}".encode()).hexdigest()


def parse(raw):
    event = json.loads(raw)
    if not isinstance(event, dict) or set(event) != FIELDS:
        raise ValueError("invalid_envelope")
    order, version = event["order_id"], event["version"]
    if (type(order) is not str or not ORDER.fullmatch(order) or type(version) is not int or version != 1
            or event["event_id"] != event_id(order, version)
            or type(event["schema_version"]) is not int or event["schema_version"] != 1
            or event["event_type"] != "order_snapshot" or event["status"] not in STATUS
            or event["data_origin"] != ORIGIN or event["source_system"] != SOURCE_SYSTEM):
        raise ValueError("invalid_identity_or_version")
    dates = [datetime.fromisoformat(event[k]) for k in ("event_at", "produced_at")]
    if any(value.utcoffset() is None for value in dates) or dates[1] < dates[0]:
        raise ValueError("invalid_event_clock")
    items = event["items"]
    if not isinstance(items, list) or not 0 <= len(items) <= 50:  # zero-quantity source lines are dropped at export
        raise ValueError("invalid_items")
    seen = set()
    for item in items:
        if (not isinstance(item, dict) or set(item) != {"product_id", "quantity", "unit_price_vnd"}
                or any(type(v) is not int for v in item.values())
                or not 1 <= item["product_id"] <= 10_000 or not 1 <= item["quantity"] <= 1000
                or not 0 <= item["unit_price_vnd"] <= 1_000_000_000 or item["product_id"] in seen):
            raise ValueError("invalid_item_value")
        seen.add(item["product_id"])
    event["items"] = sorted(items, key=lambda item: item["product_id"])
    semantic = {k: v for k, v in event.items() if k != "produced_at"}
    event["payload_sha256"] = hashlib.sha256(json.dumps(semantic, sort_keys=True).encode()).hexdigest()
    event["units"] = sum(x["quantity"] for x in items)
    event["amount_vnd"] = sum(x["quantity"] * x["unit_price_vnd"] for x in items)
    return event
