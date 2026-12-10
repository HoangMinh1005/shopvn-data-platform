"""Airflow Logistics adapters. Capture and publication run separately from Spark analytics."""

import json
from datetime import timedelta
from zoneinfo import ZoneInfo

from shopvn.clients.trino import trino_query
from shopvn.common.time import utc_instant
from shopvn.ingestion.logistics import capture
from shopvn.orchestration import ops
from shopvn.orchestration.artifacts import folder


def extract(**context):
    run = context["dag_run"]
    key = ops.run_key(run.run_id, "shopvn_logistics_operations")
    params = context["params"]
    start = params["start_date"]
    if not start:
        logical = utc_instant(context.get("logical_date") or run.run_after)
        start = (logical.astimezone(ZoneInfo("Asia/Ho_Chi_Minh")).date() - timedelta(days=1)).isoformat()
    end = params["end_date"] or start
    path = folder(key) / "logistics"
    with ops.connection() as conn:
        conn.execute("""INSERT INTO ops.logistics_run(run_key,dag_run_id,start_date,end_date,status,run_type)
                        VALUES(%s,%s,%s,%s,'running',%s) ON CONFLICT (run_key) DO NOTHING""",
                     (key, run.run_id, start, end, getattr(run.run_type, "value", run.run_type)))
    manifest = json.loads(capture(start, end, path, max_orders=params["max_orders"]).read_text(encoding="utf-8"))
    counts = manifest["counts"]
    with ops.connection() as conn:
        conn.execute("""UPDATE ops.logistics_run SET requested=%s,found=%s,not_found=%s,
                        transport_failed=%s,request_attempts=%s,capture_sha256=%s WHERE run_key=%s""",
                     (manifest["requested"], counts["success"], counts["not_found"], counts["transport_failed"],
                      sum(len(b["attempts"]) for b in manifest["batches"]), manifest["sha256"], key))
    return str(path)


def verify(**context):
    path = folder(ops.run_key(context["dag_run"].run_id, "shopvn_logistics_operations")) / "logistics"
    manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
    state = json.loads((path / "publication.json").read_text(encoding="utf-8"))
    digest = state["capture_sha256"]
    totals = trino_query("SELECT fetch_status, sum(orders) FROM lakehouse.analytics.mart_operations_daily "
                         f"WHERE capture_sha256 = '{digest}' GROUP BY 1")
    if state["status"] != "published" or dict(totals) != {k: v for k, v in manifest["counts"].items() if v}:
        raise ValueError("Published Logistics coverage mismatch")
    counts = manifest["counts"]
    with ops.connection() as conn:
        conn.execute("""UPDATE ops.logistics_run SET status='success', requested=%s, found=%s,
                     not_found=%s, transport_failed=%s, request_attempts=%s, capture_sha256=%s,
                     finished_at=now() WHERE dag_run_id=%s""",
                     (manifest["requested"], counts["success"], counts["not_found"], counts["transport_failed"],
                      sum(len(b["attempts"]) for b in manifest["batches"]), digest, context["dag_run"].run_id))


def fail(context):
    with ops.connection() as conn:
        conn.execute("UPDATE ops.logistics_run SET status='failed',finished_at=now() WHERE dag_run_id=%s",
                     (context["dag_run"].run_id,))
