"""Spark submit adapter for subject marts."""

import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder")
    parser.add_argument("--publish", action="store_true")
    parser.add_argument("--force-failure", action="store_true")
    args = parser.parse_args()
    from shopvn.common.spark_runtime import session
    from shopvn.pipelines.subject_marts import run

    folder = Path(args.folder)
    folder.mkdir(parents=True, exist_ok=True)
    spark = session("shopvn-subject-marts")
    try:
        result = run(spark, folder, publish=args.publish, force_failure=args.force_failure)
        (folder / "result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        print(json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
