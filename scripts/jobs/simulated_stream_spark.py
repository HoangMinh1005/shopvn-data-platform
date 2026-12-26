"""Spark-submit entry point for the isolated simulator stream."""

import argparse


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--continuous", action="store_true")
    parser.add_argument("--max-offsets", type=int, default=1000)
    parser.add_argument("--defer-analytics", action="store_true")
    parser.add_argument("--scope", default="", help="Separate topic, tables and checkpoint; empty means the bounded scenario")
    parser.add_argument("--kind", default="simulated", choices=("simulated", "replay"))
    args = parser.parse_args()
    from shopvn.common.spark_runtime import session
    from shopvn.pipelines import simulated_stream

    simulated_stream.configure(args.scope, args.kind)
    run = simulated_stream.run
    spark = session("shopvn-simulated-orders")
    runtime = "/workspace/runtime/streaming/orders-" + (args.scope or "v1")
    try:
        run(spark, runtime, "kafka:9092",
            continuous=args.continuous, max_offsets=args.max_offsets, defer_analytics=args.defer_analytics)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
