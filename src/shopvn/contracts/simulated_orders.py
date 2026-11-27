"""Versioned synthetic order snapshots; deliberately incompatible with source pipelines."""

import hashlib
import json
import re
from datetime import datetime

ORDER = re.compile(r"sim-[0-9]{1,10}-[0-9]{1,7}")
STATUS = {1: "placed", 2: "paid", 3: "completed"}
FIELDS = {"schema_version", "event_id", "event_type", "event_at", "produced_at", "order_id",
          "version", "status", "data_origin", "source_system", "items"}


def event_id(order_id, version):
    return hashlib.sha256(f"shopvn-simulator:{order_id}:{version}".encode()).hexdigest()


def parse(raw):
    event = json.loads(raw)
    if not isinstance(event, dict) or set(event) != FIELDS:
        raise ValueError("invalid_envelope")
    order, version = event["order_id"], event["version"]
    if (type(order) is not str or not ORDER.fullmatch(order) or type(version) is not int
            or version not in STATUS or event["event_id"] != event_id(order, version)
            or type(event["schema_version"]) is not int or event["schema_version"] != 1
            or event["event_type"] != "order_snapshot" or event["status"] != STATUS[version]
            or event["data_origin"] != "simulated" or event["source_system"] != "simulator/shopvn"):
        raise ValueError("invalid_identity_or_version")
    dates = [datetime.fromisoformat(event[k]) for k in ("event_at", "produced_at")]
    if any(value.utcoffset() is None for value in dates) or dates[1] < dates[0]:
        raise ValueError("invalid_event_clock")
    items = event["items"]
    if not isinstance(items, list) or not 1 <= len(items) <= 20:
        raise ValueError("invalid_items")
    seen = set()
    for item in items:
        if (not isinstance(item, dict) or set(item) != {"product_id", "quantity", "unit_price_vnd"}
                or any(type(v) is not int for v in item.values())
                or not 1 <= item["product_id"] <= 2000 or not 1 <= item["quantity"] <= 100
                or not 1 <= item["unit_price_vnd"] <= 1_000_000_000 or item["product_id"] in seen):
            raise ValueError("invalid_item_value")
        seen.add(item["product_id"])
    event["items"] = sorted(items, key=lambda item: item["product_id"])
    semantic = {k: v for k, v in event.items() if k != "produced_at"}
    event["payload_sha256"] = hashlib.sha256(json.dumps(semantic, sort_keys=True).encode()).hexdigest()
    event["units"] = sum(x["quantity"] for x in items)
    event["amount_vnd"] = sum(x["quantity"] * x["unit_price_vnd"] for x in items)
    return event
