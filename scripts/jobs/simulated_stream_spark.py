"""Spark-submit entry point for the isolated simulator stream."""

import argparse


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--continuous", action="store_true")
    parser.add_argument("--max-offsets", type=int, default=1000)
    parser.add_argument("--defer-analytics", action="store_true")
    args = parser.parse_args()
    from shopvn.common.spark_runtime import session
    from shopvn.pipelines.simulated_stream import run

    spark = session("shopvn-simulated-orders")
    try:
        run(spark, "/workspace/runtime/streaming/orders-v1", "kafka:9092",
            continuous=args.continuous, max_offsets=args.max_offsets, defer_analytics=args.defer_analytics)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
