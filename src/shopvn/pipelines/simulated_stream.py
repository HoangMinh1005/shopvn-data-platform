"""At-least-once Kafka ingestion with durable offset and event identity deduplication."""

import json
from functools import partial
from pathlib import Path

from shopvn.contracts import simulated_orders, source_replay_orders

BRONZE = "shopvn.simulated_bronze.order_events"
# Contract in use: the simulator (default) or real source orders replayed through the same pipeline.
ORIGIN, DONE, PARSE = "simulated", "completed", simulated_orders.parse
SILVER = "shopvn.simulated_silver.order_events"
REJECTS = "shopvn.simulated_silver.order_event_rejections"
MART = "shopvn.simulated_analytics.mart_simulated_orders_daily"
FLOW = "shopvn.simulated_analytics.stream_flow_run"
TOPIC = "shopvn.simulated.orders.v1"


def configure(scope="", kind="simulated"):
    """Point every name at a separate scope (topic, tables) so a new run never mixes with an older one."""
    global BRONZE, SILVER, REJECTS, MART, FLOW, TOPIC, ORIGIN, DONE, PARSE
    if kind == "replay":
        ORIGIN, DONE, PARSE = (source_replay_orders.ORIGIN, source_replay_orders.DONE, source_replay_orders.parse)
    elif kind != "simulated":
        raise ValueError("kind must be simulated or replay")
    if not scope:
        return
    if not scope.isidentifier() or not scope.islower():
        raise ValueError("Scope must be a lowercase identifier")
    BRONZE = f"shopvn.simulated_bronze.order_events_{scope}"
    SILVER = f"shopvn.simulated_silver.order_events_{scope}"
    REJECTS = f"shopvn.simulated_silver.order_event_rejections_{scope}"
    MART = f"shopvn.simulated_analytics.mart_simulated_orders_daily_{scope}"
    FLOW = f"shopvn.simulated_analytics.stream_flow_run_{scope}"
    TOPIC = f"shopvn.{'source' if kind == 'replay' else 'simulated'}.{scope}.v1"
PARSED_SCHEMA = "error STRING,event_id STRING,order_id STRING,version INT,status STRING,event_at STRING,payload_sha256 STRING,units LONG,amount_vnd LONG,items_json STRING"


def decode(raw, key, parse_fn=simulated_orders.parse):
    try:
        e = parse_fn(raw)
        if key != e["order_id"]:
            raise ValueError("order_key_mismatch")
        return (None, *(e[k] for k in ("event_id", "order_id", "version", "status", "event_at", "payload_sha256", "units", "amount_vnd")),
                json.dumps(e["items"], sort_keys=True))
    except (ValueError, TypeError, KeyError, OverflowError):
        return ("invalid_order_snapshot", *([None] * 9))


def append_offsets(spark, batch):
    """Commit Kafka offsets idempotently before advancing the Spark checkpoint."""
    from pyspark.sql import functions as f

    from shopvn.common.iceberg import with_hash

    for ns in ("simulated_bronze", "simulated_silver", "simulated_analytics"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS shopvn.{ns}")
    arrivals = with_hash(batch.selectExpr(
        "topic", "partition", "offset", "timestamp AS broker_timestamp",
        "CAST(key AS STRING) kafka_key", "CAST(value AS STRING) payload"),
        "offset_key", ["topic", "partition", "offset"]).withColumn("data_origin", f.lit(ORIGIN))
    if spark.catalog.tableExists(BRONZE):
        arrivals.createOrReplaceTempView("kafka_arrivals")
        try:
            spark.sql(f"""MERGE INTO {BRONZE} b USING kafka_arrivals a ON b.offset_key=a.offset_key
                       WHEN NOT MATCHED THEN INSERT *""")
        finally:
            spark.catalog.dropTempView("kafka_arrivals")
    else:
        arrivals.writeTo(BRONZE).using("iceberg").create()


def reduce_bronze(spark, runtime, batch_id=None):
    """Classify all durable offsets once, then publish the simulated-only marts."""
    from pyspark.sql import Window
    from pyspark.sql import functions as f

    from shopvn.common.iceberg import replace_table

    metrics_path = runtime / "metrics.json"
    if not spark.catalog.tableExists(BRONZE):
        return
    bronze_snapshot = spark.sql(f"SELECT snapshot_id FROM {BRONZE}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
    try:
        previous = json.loads(metrics_path.read_text())
        if previous.get("bronze_snapshot") == bronze_snapshot:
            return
    except (OSError, ValueError, AttributeError):
        pass

    parsed = (spark.read.option("snapshot-id", str(bronze_snapshot)).table(BRONZE)
              .withColumn("decoded", f.udf(partial(decode, parse_fn=PARSE), PARSED_SCHEMA)("payload", "kafka_key"))
              .select("topic", "partition", "offset", "broker_timestamp", "data_origin", "decoded.*").cache())
    try:
        valid = parsed.filter("error IS NULL")
        conflicts = (valid.groupBy("event_id").agg(f.min("payload_sha256").alias("first"),
                                                   f.max("payload_sha256").alias("last"))
                     .filter("first<>last").select("event_id"))
        conflict_rows = valid.join(conflicts, "event_id").withColumn("error", f.lit("event_payload_conflict"))
        invalid = parsed.filter("error IS NOT NULL").unionByName(conflict_rows)
        non_conflicting = valid.join(conflicts, "event_id", "left_anti")
        identity_rank = Window.partitionBy("event_id").orderBy("partition", "offset")
        distinct_events = non_conflicting.withColumn("rank", f.row_number().over(identity_rank)).filter("rank=1").drop("rank")
        order_rank = Window.partitionBy("order_id").orderBy(f.desc("version"))
        latest = (distinct_events.join(conflict_rows.select("order_id").distinct(), "order_id", "left_anti")
                  .withColumn("rank", f.row_number().over(order_rank)).filter(f"rank=1 AND status='{DONE}'"))
        daily = (latest.withColumn("business_date", f.to_date(f.from_utc_timestamp(f.to_timestamp("event_at"), "Asia/Ho_Chi_Minh")))
                 .groupBy("business_date", "data_origin").agg(f.count("*").alias("completed_orders"),
                     f.sum("units").alias("simulated_units"), f.sum("amount_vnd").alias("simulated_merchandise_vnd"),
                     f.max(f.to_timestamp("event_at")).alias("data_as_of"))
                 .withColumn("published_at", f.current_timestamp()).withColumn("coverage_status", f.lit("simulation_only")))
        errors, accepted, valid_count, bad_conflicts = invalid.count(), distinct_events.count(), non_conflicting.count(), conflicts.count()
        totals = daily.agg(f.sum("completed_orders").alias("completed_orders"),
                           f.sum("simulated_merchandise_vnd").alias("amount_vnd")).first().asDict()
        if parsed.count() != errors + valid_count:
            raise ValueError("Simulated offset classification does not reconcile")
        replace_table(spark, invalid, REJECTS, runtime / "stage")
        replace_table(spark, distinct_events, SILVER, runtime / "stage")
        replace_table(spark, daily, MART, runtime / "stage")
        # One row of stage counts for the Portal Kafka view (Trino cannot read Bronze/Silver by design).
        flow_row = (int(bronze_snapshot), valid_count + errors, accepted, errors, valid_count - accepted,
                    bad_conflicts, int(totals["completed_orders"] or 0), int(totals["amount_vnd"] or 0))
        flow = (spark.createDataFrame([flow_row], schema="bronze_snapshot long, kafka_offsets long, "
                "accepted_events long, rejected_events long, duplicate_events long, conflict_ids long, "
                "completed_orders long, simulated_merchandise_vnd long")
                .withColumn("published_at", f.current_timestamp()))
        replace_table(spark, flow, FLOW, runtime / "stage")
        status = dict(batch_id=batch_id, bronze_snapshot=bronze_snapshot,
                      offsets=valid_count + errors, accepted=accepted, rejections=errors,
                      duplicates=valid_count - accepted, conflict_ids=bad_conflicts, **totals)
        tmp = runtime / "metrics.partial"
        tmp.write_text(json.dumps(status, indent=2), encoding="utf-8")
        tmp.replace(metrics_path)
        print(json.dumps(status), flush=True)
    finally:
        parsed.unpersist()


def run(spark, runtime, brokers, *, continuous=False, max_offsets=1000, defer_analytics=False):
    from shopvn.common.spark_runtime import acquire_writer_lock

    runtime = Path(runtime)
    runtime.mkdir(parents=True, exist_ok=True)
    if not 1 <= max_offsets <= 30_000:
        raise ValueError("Invalid local backpressure bound")
    if continuous and defer_analytics:
        raise ValueError("Deferred analytics is only available for bounded runs")

    def commit(batch, batch_id):
        if batch.isEmpty():
            return
        lock = acquire_writer_lock(batch.sparkSession)
        try:
            append_offsets(batch.sparkSession, batch)
            if not defer_analytics:
                reduce_bronze(batch.sparkSession, runtime, batch_id)
        finally:
            lock.close()

    source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", brokers)
              .option("subscribe", TOPIC).option("startingOffsets", "earliest")
              .option("failOnDataLoss", "true").option("maxOffsetsPerTrigger", max_offsets).load())
    stream = (source.writeStream.option("checkpointLocation", str(runtime / "checkpoint"))
              .foreachBatch(commit))
    # SIGINT/termination can be resumed with the same persistent checkpoint and offset-dedup sink.
    query = (stream.trigger(processingTime="10 seconds") if continuous else stream.trigger(availableNow=True)).start()
    try:
        query.awaitTermination()
        if defer_analytics:
            # Rebuild even with no new Kafka input if the previous process committed
            # Bronze offsets and was interrupted before publication.
            lock = acquire_writer_lock(spark)
            try:
                reduce_bronze(spark, runtime)
            finally:
                lock.close()
    finally:
        if query.isActive:
            query.stop()
        (runtime / "progress.json").write_text(json.dumps(query.recentProgress, indent=2), encoding="utf-8")
