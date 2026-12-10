"""Generate bounded synthetic order lifecycle events on stdout for Kafka's console producer."""

import argparse
import json
import time
from datetime import datetime, timezone

from shopvn.simulation import WEEKLY_VOLUMES, events, weekly_events


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--seed", type=int, required=True)
    cli.add_argument("--orders", type=int, default=100)
    cli.add_argument("--rate", type=float, default=30)
    cli.add_argument("--anchor", required=True, help="Explicit aware timestamp; reuse for deterministic replay")
    cli.add_argument("--exercise", action="store_true")
    cli.add_argument("--weekly", action="store_true", help="Seven-day baseline and flash-sale scenario")
    args = cli.parse_args()
    now = datetime.fromisoformat(args.anchor)
    count = sum(WEEKLY_VOLUMES) if args.weekly else args.orders
    if (not 0 <= args.seed <= 9_999_999_999 or not 1 <= count <= 10_000
            or not 1 <= args.rate <= 300 or (count * 3 + 2) / args.rate > 900
            or now.utcoffset() is None or now > datetime.now(timezone.utc)):
        cli.error("Bounds: 1–10,000 orders, 1–300 events/s and <=900s duration; use aware non-future anchor")
    stream = weekly_events(args.seed, now, exercise=args.exercise) if args.weekly else events(
        args.seed, args.orders, now, exercise=args.exercise)
    for event in stream:
        print(event["order_id"] + "\t" + json.dumps(event, separators=(",", ":")), flush=True)
        time.sleep(1 / args.rate)


if __name__ == "__main__":
    main()
