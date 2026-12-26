"""Read-only logistics captures. No raw API bodies or recipient contact data are persisted."""

import argparse
import hashlib
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path

from shopvn.common.environment import load_env
from shopvn.config import ProjectPaths

FIELDS = (
    "order_id", "carrier", "status", "shipped_at", "actual_delivery_date",
    "estimated_delivery_date", "recipient_province", "recipient_district",
    "delivery_attempts", "failure_reason",
)
STATUSES = {"picked_up", "in_transit", "delivered", "failed", "returned"}
REASONS = {"not_at_home", "wrong_address", "refused", "phone_off", "cannot_locate"}


def sanitize(row):
    if row.get("status") not in STATUSES:
        raise ValueError("Invalid shipment status")
    safe = {k: row.get(k) for k in FIELDS}
    for key in ("shipped_at", "actual_delivery_date"):
        value = safe[key]
        if value is not None:
            parsed = datetime.fromisoformat(value)
            # Keep the shipment, but do not derive timing metrics without an explicit offset.
            safe[key] = None if parsed.utcoffset() is None else parsed.isoformat()
    if safe["estimated_delivery_date"] is not None:
        safe["estimated_delivery_date"] = date.fromisoformat(safe["estimated_delivery_date"]).isoformat()
    attempts = safe["delivery_attempts"]
    if attempts is not None and (type(attempts) is not int or attempts < 0):
        raise ValueError("Invalid delivery attempts")
    if safe["failure_reason"] not in REASONS:
        safe["failure_reason"] = None
    for key in ("carrier", "recipient_province", "recipient_district"):
        if safe[key] is not None and (not isinstance(safe[key], str) or len(safe[key]) > 128):
            raise ValueError("Invalid shipment dimension")
    return safe


def parse_response(payload, ids):
    # The API omits empty arrays (a batch where every order is found has no not_found key).
    # Identity and count checks below still require every requested ID to be answered.
    ships, missing = payload.get("shipments", []), payload.get("not_found", [])
    if not isinstance(ships, list) or not isinstance(missing, list):
        raise ValueError("Invalid batch response shape")
    keys = [row["order_id"] for row in ships] + missing
    if len(keys) != len(set(keys)) or set(keys) != set(ids):
        raise ValueError("Response identity does not reconcile to request")
    if payload.get("count", len(ships)) != len(ships) or payload.get("not_found_count", len(missing)) != len(missing):
        raise ValueError("Batch response counts disagree")
    return {row["order_id"]: ("success", sanitize(row)) for row in ships} | {
        key: ("not_found", {}) for key in missing
    }


class LogisticsClient:
    def __init__(self, base, key, *, opener=urllib.request.urlopen, sleep=time.sleep, clock=time.monotonic):
        self.base, self.key, self.opener, self.sleep, self.clock = base.rstrip("/"), key, opener, sleep, clock
        self.next_request = 0.0

    def batch(self, ids):
        if not 1 <= len(ids) <= 50 or len(ids) != len(set(ids)):
            raise ValueError("Expected 1–50 distinct source order IDs")
        request = urllib.request.Request(
            self.base + "/v1/shipments?" + urllib.parse.urlencode({"order_ids": ",".join(ids)}),
            headers={"X-API-Key": self.key},
        )
        retries, audit = {}, []
        while True:
            self.sleep(max(0, self.next_request - self.clock()))
            self.next_request = self.clock() + 0.67  # At most 90 requests/minute per serial capture.
            retry_after = None
            try:
                with self.opener(request, timeout=10) as response:
                    payload = json.loads(response.read(2_000_001))
                rows = parse_response(payload, ids)
                return rows, [*audit, 200]
            except urllib.error.HTTPError as exc:
                code = exc.code
                with exc:
                    if code == 429:
                        try:
                            retry_after = float(json.loads(exc.read(8192))["retry_after"])
                        except (KeyError, ValueError, TypeError):
                            retry_after = 60
            except (TimeoutError, urllib.error.URLError):
                code = "transport"
            except (ValueError, KeyError, TypeError, AttributeError):
                code = "invalid_response"
            audit.append(code)
            used = retries.get(code, 0)
            retries[code] = used + 1
            if code in (400, 401, 403):
                raise RuntimeError(f"Logistics request rejected HTTP {code}")
            if code == 404 and len(ids) == 1:
                return {ids[0]: ("not_found", {})}, audit
            if code == 429 and used < 2 and retry_after is not None and 0 <= retry_after <= 120:
                self.sleep(retry_after)
            elif code == "transport" and used < 3:
                self.sleep(2 ** used)
            elif code == 500 and used == 0:
                self.sleep(1)
            else:
                return {key: ("transport_failed", {}) for key in ids}, audit


def source_orders(start, end):
    import psycopg

    with psycopg.connect(
        host=os.getenv("SHOPVN_DB_HOST", "127.0.0.1"),
        port=os.getenv("SHOPVN_DB_HOST_PORT", "5434"),
        dbname=os.getenv("SHOPVN_DB_NAME", "shopvn"),
        user=os.environ["SHOPVN_DB_READER_USER"], password=os.environ["SHOPVN_DB_READER_PASSWORD"],
        connect_timeout=5, options="-c default_transaction_read_only=on",
    ) as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        snapshot, observed = conn.execute("SELECT pg_current_snapshot()::text, statement_timestamp()").fetchone()
        rows = conn.execute(
            "SELECT order_id, order_date, channel FROM orders WHERE order_date BETWEEN %s AND %s ORDER BY order_id",
            (start, end),
        ).fetchall()
    return rows, snapshot, observed


def capture(start, end, folder, *, max_orders=10_000):
    paths = ProjectPaths.from_env()
    load_env(paths.project_root / ".env")
    if not date.fromisoformat(start) <= date.fromisoformat(end) or not 1 <= max_orders <= 250_000:
        raise ValueError("Invalid capture scope")
    folder = Path(folder)
    manifest = folder / "manifest.json"
    if manifest.exists():
        previous = json.loads(manifest.read_text(encoding="utf-8"))
        if (previous["start"], previous["end"]) != (start, end):
            raise ValueError("Capture ID already belongs to a different scope")
        return manifest
    orders, snapshot, observed = source_orders(start, end)
    if not orders or len(orders) > max_orders:
        raise ValueError("Empty cohort or cohort exceeds explicit capture bound; split dates")
    folder.mkdir(parents=True, exist_ok=True)
    client = LogisticsClient(os.getenv("SHOPVN_LOGISTICS_API_URL", "http://127.0.0.1:8000"), os.environ["SHOPVN_LOGISTICS_API_KEY"])
    counts = {state: 0 for state in ("success", "not_found", "transport_failed")}
    digest = hashlib.sha256()
    audit = []
    partial = folder / "shipments.partial"
    with partial.open("wb") as out:
        for i in range(0, len(orders), 50):
            group = orders[i:i + 50]
            result, attempts = client.batch([key for key, _, _ in group])
            now = datetime.now(timezone.utc).isoformat()
            audit.append({"batch": i // 50, "count": len(group), "attempts": attempts, "observed_at": now})
            for key, day, channel in group:
                state, shipment = result[key]
                counts[state] += 1
                row = dict(shipment, order_id=key, order_date=str(day), channel=channel, fetch_status=state, observed_at=now)
                wire = (json.dumps(row, ensure_ascii=False) + "\n").encode()
                digest.update(wire)
                out.write(wire)
    partial.replace(folder / "shipments.jsonl")
    tmp = folder / "manifest.partial"
    tmp.write_text(json.dumps({
        "contract_version": 1, "start": start, "end": end, "source_snapshot": snapshot,
        "source_observed_at": observed.isoformat(), "capture_completed_at": datetime.now(timezone.utc).isoformat(),
        "requested": len(orders), "counts": counts, "sha256": digest.hexdigest(), "batches": audit,
    }, indent=2), encoding="utf-8")
    tmp.replace(manifest)
    print(f"Logistics {start}..{end}: {len(orders)} requested, {counts}", flush=True)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start")
    parser.add_argument("end")
    parser.add_argument("folder")
    parser.add_argument("--max-orders", type=int, default=10_000)
    args = parser.parse_args()
    capture(args.start, args.end, args.folder, max_orders=args.max_orders)


if __name__ == "__main__":
    main()
