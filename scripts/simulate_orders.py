"""Generate bounded synthetic order lifecycle events on stdout for Kafka's console producer."""

import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone

from shopvn.contracts.simulated_orders import STATUS, event_id


def events(seed, orders, now, *, exercise=False):
    randomizer = random.Random(seed)
    for i in range(orders):
        oid = f"sim-{seed}-{i}"
        items = [{"product_id": p, "quantity": randomizer.randint(1, 5),
                  "unit_price_vnd": randomizer.randint(100, 10000) * 1000}
                 for p in randomizer.sample(range(1, 2001), randomizer.randint(1, 4))]
        sequence = (1, 3, 2) if exercise and i == 0 else (1, 2, 3)
        for v in sequence:
            value = dict(schema_version=1, event_id=event_id(oid, v), event_type="order_snapshot",
                         order_id=oid, version=v, status=STATUS[v], data_origin="simulated",
                         source_system="simulator/shopvn", event_at=(now - timedelta(hours=4-v)).isoformat(),
                         produced_at=now.isoformat(), items=items)
            yield value
            if exercise and i == 0 and v == 2:
                yield value  # exact duplicate delivered at a distinct Kafka offset
            if exercise and i == 1 and v == 3:
                yield dict(value, items=[dict(items[0], quantity=items[0]["quantity"] + 1), *items[1:]])


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--seed", type=int, required=True)
    cli.add_argument("--orders", type=int, default=100)
    cli.add_argument("--rate", type=float, default=30)
    cli.add_argument("--anchor", required=True, help="Explicit aware timestamp; reuse for deterministic replay")
    cli.add_argument("--exercise", action="store_true")
    args = cli.parse_args()
    now = datetime.fromisoformat(args.anchor)
    if (not 0 <= args.seed <= 9_999_999_999 or not 1 <= args.orders <= 10_000
            or not 1 <= args.rate <= 300 or (args.orders * 3 + 2) / args.rate > 900
            or now.utcoffset() is None or now > datetime.now(timezone.utc)):
        cli.error("Bounds: 1–10,000 orders, 1–300 events/s and <=900s duration; use aware non-future anchor")
    for event in events(args.seed, args.orders, now, exercise=args.exercise):
        print(event["order_id"] + "\t" + json.dumps(event, separators=(",", ":")), flush=True)
        time.sleep(1 / args.rate)


if __name__ == "__main__":
    main()
