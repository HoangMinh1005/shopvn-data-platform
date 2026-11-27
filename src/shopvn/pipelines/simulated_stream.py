"""At-least-once Kafka ingestion with durable offset and event identity deduplication."""

import json
from pathlib import Path

from shopvn.contracts.simulated_orders import parse

BRONZE = "shopvn.simulated_bronze.order_events"
SILVER = "shopvn.simulated_silver.order_events"
REJECTS = "shopvn.simulated_silver.order_event_rejections"
MART = "shopvn.simulated_analytics.mart_simulated_orders_daily"
PARSED_SCHEMA = "error STRING,event_id STRING,order_id STRING,version INT,status STRING,event_at STRING,payload_sha256 STRING,units LONG,amount_vnd LONG,items_json STRING"


def decode(raw, key):
    try:
        e = parse(raw)
        if key != e["order_id"]:
            raise ValueError("order_key_mismatch")
        return (None, *(e[k] for k in ("event_id", "order_id", "version", "status", "event_at", "payload_sha256", "units", "amount_vnd")),
                json.dumps(e["items"], sort_keys=True))
    except (ValueError, TypeError, KeyError, OverflowError):
        return ("invalid_order_snapshot", *([None] * 9))


def publish_batch(spark, batch, batch_id, runtime):
    from pyspark.sql import Window
    from pyspark.sql import functions as f

    from shopvn.common.iceberg import replace_table, with_hash
    from shopvn.common.spark_runtime import acquire_writer_lock

    if batch.isEmpty():
        return
    lock = acquire_writer_lock(spark)
    try:
        for ns in ("simulated_bronze", "simulated_silver", "simulated_analytics"):
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS shopvn.{ns}")
        arrivals = with_hash(batch.selectExpr("topic", "partition", "offset", "timestamp AS broker_timestamp",
                                              "CAST(key AS STRING) kafka_key", "CAST(value AS STRING) payload"),
                             "offset_key", ["topic", "partition", "offset"])
        arrivals = arrivals.withColumn("data_origin", f.lit("simulated"))
        if spark.catalog.tableExists(BRONZE):
            arrivals.createOrReplaceTempView("kafka_arrivals")
            spark.sql(f"""MERGE INTO {BRONZE} b USING kafka_arrivals a ON b.offset_key=a.offset_key
                       WHEN NOT MATCHED THEN INSERT *""")
        else:
            arrivals.writeTo(BRONZE).using("iceberg").create()

        # The local bounded demo rebuilds from durable Bronze, including all prior event IDs.
        parsed = (spark.table(BRONZE).withColumn("decoded", f.udf(decode, PARSED_SCHEMA)("payload", "kafka_key"))
                  .select("topic", "partition", "offset", "broker_timestamp", "data_origin", "decoded.*").cache())
        valid = parsed.filter("error IS NULL")
        conflicts = (valid.groupBy("event_id").agg(f.countDistinct("payload_sha256").alias("variants"))
                     .filter("variants>1").select("event_id"))
        conflict_rows = valid.join(conflicts, "event_id").withColumn("error", f.lit("event_payload_conflict"))
        invalid = parsed.filter("error IS NOT NULL").unionByName(conflict_rows)
        non_conflicting = valid.join(conflicts, "event_id", "left_anti")
        identity_rank = Window.partitionBy("event_id").orderBy("partition", "offset")
        distinct_events = non_conflicting.withColumn("rank", f.row_number().over(identity_rank)).filter("rank=1").drop("rank")
        order_rank = Window.partitionBy("order_id").orderBy(f.desc("version"))
        latest = (distinct_events.join(conflict_rows.select("order_id").distinct(), "order_id", "left_anti")
                  .withColumn("rank", f.row_number().over(order_rank)).filter("rank=1 AND status='completed'"))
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
        status = dict(batch_id=batch_id, offsets=valid_count + errors, accepted=accepted, rejections=errors,
                      duplicates=valid_count - accepted, conflict_ids=bad_conflicts, **totals)
        tmp = runtime / "metrics.partial"
        tmp.write_text(json.dumps(status, indent=2), encoding="utf-8")
        tmp.replace(runtime / "metrics.json")
        parsed.unpersist()
        print(json.dumps(status), flush=True)
    finally:
        lock.close()


def run(spark, runtime, brokers, *, continuous=False, max_offsets=1000):
    runtime = Path(runtime)
    runtime.mkdir(parents=True, exist_ok=True)
    if not 1 <= max_offsets <= 30_000:
        raise ValueError("Invalid local backpressure bound")
    source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", brokers)
              .option("subscribe", "shopvn.simulated.orders.v1").option("startingOffsets", "earliest")
              .option("failOnDataLoss", "true").option("maxOffsetsPerTrigger", max_offsets).load())
    stream = (source.writeStream.option("checkpointLocation", str(runtime / "checkpoint"))
              .foreachBatch(lambda batch, bid: publish_batch(batch.sparkSession, batch, bid, runtime)))
    # SIGINT/termination can be resumed with the same persistent checkpoint and offset-dedup sink.
    query = (stream.trigger(processingTime="10 seconds") if continuous else stream.trigger(availableNow=True)).start()
    try:
        query.awaitTermination()
    finally:
        if query.isActive:
            query.stop()
        (runtime / "progress.json").write_text(json.dumps(query.recentProgress, indent=2), encoding="utf-8")
