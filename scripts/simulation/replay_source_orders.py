"""Print real source orders (read-only) as replay events for Kafka's console producer: key<TAB>json per line.

Each order is one snapshot at its created_at, carrying the status recorded in the source.
Reads through the source container's psql as the read-only reader role; the session is forced read-only.
"""

import argparse
import json
import subprocess
import time
from datetime import datetime, timedelta, timezone

from shopvn.contracts.source_replay_orders import ORIGIN, SOURCE_SYSTEM, event_id

VN = timezone(timedelta(hours=7))
QUERY = """
SELECT o.order_id || E'\\t' || o.status || E'\\t' || to_char(o.created_at, 'YYYY-MM-DD"T"HH24:MI:SS.US') || E'\\t' ||
       COALESCE(json_agg(json_build_object('product_id', i.product_id, 'quantity', i.quantity,
                'unit_price_vnd', round(i.unit_price)::bigint) ORDER BY i.product_id)
                FILTER (WHERE i.item_id IS NOT NULL)::text, '[]')
FROM orders o LEFT JOIN order_items i ON i.order_id = o.order_id AND i.quantity > 0
WHERE o.order_date BETWEEN DATE '{start}' AND DATE '{end}'
GROUP BY o.order_id, o.status, o.created_at
ORDER BY o.created_at, o.order_id
{limit}
"""


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--start", required=True, help="YYYY-MM-DD, inclusive")
    cli.add_argument("--end", required=True, help="YYYY-MM-DD, inclusive")
    cli.add_argument("--limit", type=int, default=0)
    cli.add_argument("--rate", type=float, default=0, help="orders per second; 0 prints as fast as possible")
    cli.add_argument("--target-month", type=int, default=0,
                     help="move event times into this month of 2026 (same day and time of day), e.g. 12")
    cli.add_argument("--skip-before", default="",
                     help="HH:MM; with --clock, skip orders whose time of day is earlier (already produced by a previous run)")
    cli.add_argument("--clock", action="store_true",
                     help="release each order at the real clock time of its time of day, so the day fills up as it passes")
    args = cli.parse_args()
    for label in (args.start, args.end):
        datetime.strptime(label, "%Y-%m-%d")
    sql = "SET default_transaction_read_only = on; " + QUERY.format(
        start=args.start, end=args.end, limit=f"LIMIT {int(args.limit)}" if args.limit else "")
    run = subprocess.run(["docker", "exec", "shopvn-src-postgres", "psql", "-U", "shopvn_reader", "-d", "shopvn",
                          "-At", "-v", "ON_ERROR_STOP=1", "-c", sql], capture_output=True, text=True, check=True,
                         encoding="utf-8")
    for line in run.stdout.splitlines():
        if not line or line.startswith("SET"):
            continue
        order, status, created, items = line.split("\t")
        if args.skip_before and args.clock and datetime.fromisoformat(created).time() < datetime.strptime(args.skip_before, "%H:%M").time():
            continue
        if args.target_month:
            # Same day of month and time of day, moved into the target month so the orders show up as current days.
            created = f"2026-{args.target_month:02d}-{created[8:]}"
        event_at = created + "+07:00"
        if args.clock:
            due = datetime.combine(datetime.now(VN).date(), datetime.fromisoformat(created).time(), tzinfo=VN)
            wait = (due - datetime.now(VN)).total_seconds()
            if wait > 0:
                time.sleep(wait)
        event = {"schema_version": 1, "event_id": event_id(order, 1), "event_type": "order_snapshot",
                 "event_at": event_at, "produced_at": event_at, "order_id": order, "version": 1,
                 "status": status, "data_origin": ORIGIN, "source_system": SOURCE_SYSTEM,
                 "items": json.loads(items)}
        print(order + "\t" + json.dumps(event, separators=(",", ":")), flush=True)
        if args.rate:
            time.sleep(1 / args.rate)


if __name__ == "__main__":
    main()
