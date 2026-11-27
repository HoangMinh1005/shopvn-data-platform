"""Spark submit entry point for S3 Operations."""

import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder")
    parser.add_argument("--publish", action="store_true")
    parser.add_argument("--force-failure", action="store_true")
    parser.add_argument("--failure-mode", choices=("force", "normal"), default="normal")
    args = parser.parse_args()
    from shopvn.common.spark_runtime import session
    from shopvn.pipelines.logistics import run

    spark = session("shopvn-logistics")
    try:
        result = run(spark, args.folder, publish=args.publish,
                     force_failure=args.force_failure or args.failure_mode == "force")
        dest = Path(args.folder) / ("publication.json" if args.publish else "validation.json")
        tmp = dest.with_suffix(".partial")
        tmp.write_text(json.dumps(result, indent=2), encoding="utf-8")
        tmp.replace(dest)
        print(json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
