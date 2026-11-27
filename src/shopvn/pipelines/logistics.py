"""Build and reconcile a date-cohort Operations publication from an immutable capture."""

import hashlib
import json
import re
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

GROUP = ("order_date", "channel", "carrier", "province", "fetch_status", "shipment_status", "failure_reason")
METRICS = ("orders", "terminal", "delivered", "failed", "returned", "duration_n", "duration_seconds",
           "attempt_n", "redelivery_n", "eta_n", "late_n")
SCHEMA = """order_id STRING, order_date DATE, channel STRING, carrier STRING, status STRING,
recipient_province STRING, recipient_district STRING, fetch_status STRING, failure_reason STRING,
shipped_at STRING, actual_delivery_date STRING, estimated_delivery_date DATE,
delivery_attempts INT, observed_at TIMESTAMP"""
TABLE = "shopvn.analytics.mart_operations_daily"


def baseline(path, manifest):
    """Independent row-level reference, including denominators and unknown coverage."""
    digest, counts, keys = hashlib.sha256(), Counter(), set()
    result = defaultdict(lambda: [0] * len(METRICS))
    with path.open("rb") as stream:
        for line in stream:
            digest.update(line)
            row = json.loads(line)
            day, key = row["order_date"], row["order_id"]
            if not manifest["start"] <= day <= manifest["end"] or key in keys:
                raise ValueError("Duplicate or out-of-scope Logistics identity")
            keys.add(key)
            state, status = row["fetch_status"], row.get("status") or "unknown"
            counts[state] += 1
            arrived, shipped, eta = (row.get(c) for c in ("actual_delivery_date", "shipped_at", "estimated_delivery_date"))
            attempts = row.get("delivery_attempts")
            delivered = status == "delivered"
            duration = None
            if delivered and arrived and shipped:
                seconds = int(datetime.fromisoformat(arrived).timestamp()) - int(datetime.fromisoformat(shipped).timestamp())
                if seconds >= 0:
                    duration = seconds
            late = None
            if delivered and arrived and eta:
                actual_day = datetime.fromisoformat(arrived).astimezone(ZoneInfo("Asia/Ho_Chi_Minh")).date().isoformat()
                late = actual_day > eta
            values = (1, status in {"delivered", "failed", "returned"}, delivered,
                      status == "failed", status == "returned", duration is not None, duration or 0,
                      attempts is not None, attempts is not None and attempts > 1, late is not None, bool(late))
            dims = (day, row["channel"], row.get("carrier") or "unknown", row.get("recipient_province") or "unknown",
                    state, status, (row.get("failure_reason") or "unknown") if status == "failed" else "not_applicable")
            result[dims] = [x + y for x, y in zip(result[dims], values, strict=True)]
    if digest.hexdigest() != manifest["sha256"] or len(keys) != manifest["requested"] or counts != Counter(manifest["counts"]):
        raise ValueError("Logistics capture checksum/count mismatch")
    if not counts["success"]:
        raise ValueError("No successful API response; do not publish")
    return dict(result)


def build(spark, frame):
    from pyspark.sql import functions as f

    def known(name):
        return f.coalesce(f.when(f.col(name) != "", f.col(name)), f.lit("unknown"))

    fact = (frame.withColumn("shipment_status", known("status"))
            .withColumn("carrier", known("carrier"))
            .withColumn("province", known("recipient_province"))
            .withColumn("district", known("recipient_district"))
            .withColumn("failure_reason", f.when(f.col("shipment_status") == "failed", known("failure_reason"))
                        .otherwise("not_applicable"))
            .withColumn("carrier_key", f.sha2("carrier", 256))
            .withColumn("geography_key", f.sha2(f.to_json(f.struct("province", "district")), 256))
            .withColumn("shipment_key", f.sha2(f.concat(f.lit("logistics:"), f.col("order_id")), 256)))
    delivery = f.to_timestamp("actual_delivery_date")
    duration = delivery.cast("long") - f.to_timestamp("shipped_at").cast("long")
    delivered = f.col("shipment_status") == "delivered"
    seconds = f.when(delivered & (duration >= 0), duration)
    late = f.when(delivered, f.to_date(f.from_utc_timestamp(delivery, "Asia/Ho_Chi_Minh")) > f.col("estimated_delivery_date"))

    def n(condition):
        return f.count(f.when(condition, 1))

    mart = fact.groupBy(*GROUP).agg(
        f.count("*").alias("orders"), n(f.col("shipment_status").isin("delivered", "failed", "returned")).alias("terminal"),
        n(delivered).alias("delivered"), n(f.col("shipment_status") == "failed").alias("failed"),
        n(f.col("shipment_status") == "returned").alias("returned"), f.count(seconds).alias("duration_n"),
        f.coalesce(f.sum(seconds), f.lit(0)).alias("duration_seconds"),
        f.count("delivery_attempts").alias("attempt_n"), n(f.col("delivery_attempts") > 1).alias("redelivery_n"),
        f.count(late).alias("eta_n"), n(late).alias("late_n"),
    )
    return fact, mart


def run(spark, folder, *, publish=False, force_failure=False):
    from pyspark.sql import functions as f

    from shopvn.common.iceberg import replace_table
    from shopvn.common.spark_runtime import acquire_writer_lock

    folder = Path(folder)
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    path = folder / "shipments.jsonl"
    expected = baseline(path, manifest)
    cap = manifest["sha256"]
    if not re.fullmatch("[a-f0-9]{64}", cap):
        raise ValueError("Invalid capture identity")
    frame = spark.read.schema(SCHEMA).option("mode", "FAILFAST").json(str(path)).cache()
    fact, mart = build(spark, frame)
    if frame.count() != manifest["requested"]:
        raise ValueError("Spark source row count mismatch")
    got = {
        tuple(str(row[c]) if c == "order_date" else row[c] for c in GROUP): [row[c] for c in METRICS]
        for row in mart.collect()
    }
    if got != expected or force_failure:
        raise ValueError("Operations candidate failed independent reconciliation")
    state = {"status": "validated", "capture_sha256": cap, "requested": manifest["requested"],
             "counts": manifest["counts"], "candidate_rows": len(got),
             "totals": dict(zip(METRICS, map(sum, zip(*got.values(), strict=True)), strict=True))}
    if not publish:
        return state
    if manifest["counts"]["transport_failed"]:
        raise ValueError("Unresolved transport failure; retain previous Operations publication")
    lock = acquire_writer_lock(spark)
    try:
        start, end = manifest["start"], manifest["end"]
        scope = f.col("order_date").between(start, end)
        observed = manifest["capture_completed_at"]
        for ns in ("bronze", "silver", "gold", "analytics"):
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS shopvn.{ns}")
        if spark.catalog.tableExists(TABLE):
            current = spark.table(TABLE).filter(scope)
            if current.filter(f.col("data_as_of") > f.to_timestamp(f.lit(observed))).limit(1).count():
                raise ValueError("Stale Logistics capture cannot overwrite newer publication")
            if current.count() == len(got) and not current.filter(f.col("capture_sha256") != cap).limit(1).count():
                return dict(state, status="published", no_op=True)
        stage = folder / "stage"
        bronze = "shopvn.bronze.logistics_capture"
        enriched = frame.withColumn("capture_sha256", f.lit(cap))
        if not spark.catalog.tableExists(bronze):
            enriched.writeTo(bronze).using("iceberg").create()
        elif not spark.table(bronze).filter(f.col("capture_sha256") == cap).limit(1).count():
            enriched.writeTo(bronze).append()

        def replace_scope(name, data):
            if spark.catalog.tableExists(name):
                data = spark.table(name).filter(~scope).unionByName(data)
            replace_table(spark, data, name, stage)

        replace_scope("shopvn.silver.logistics_order_coverage", enriched)
        replace_scope("shopvn.gold.fact_shipment", fact.filter("fetch_status = 'success'").withColumn("capture_sha256", f.lit(cap)))
        all_fact = spark.table("shopvn.gold.fact_shipment")
        replace_table(spark, all_fact.select("carrier_key", "carrier").distinct(), "shopvn.gold.dim_carrier", stage)
        replace_table(spark, all_fact.select("geography_key", "province", "district").distinct(), "shopvn.gold.dim_geography", stage)
        coverage = "not_found_present" if manifest["counts"]["not_found"] else "complete"
        candidate = (mart.withColumn("capture_sha256", f.lit(cap))
                     .withColumn("data_as_of", f.to_timestamp(f.lit(observed)))
                     .withColumn("published_at", f.current_timestamp())
                     .withColumn("coverage_status", f.lit(coverage))
                     .withColumn("data_origin", f.lit("source")))
        replace_scope(TABLE, candidate)
        return dict(state, status="published", coverage_status=coverage)
    finally:
        lock.close()
