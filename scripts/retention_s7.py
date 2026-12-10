"""Inventory old local artifacts without deleting, expiring or scheduling anything."""

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# These are review horizons, not permission to delete artifacts. Persistent metadata
# can still reference candidate and landing snapshots long after a successful run.
HORIZONS = {"orchestration/runs": 30, "marketplace/landing": 90, "direct/landing": 90,
            "subject-marts": 30, "airflow/logs": 30}


def inventory(runtime, now):
    runtime = runtime.resolve()
    result = []
    for name, days in HORIZONS.items():
        scope = runtime / name
        if not scope.is_dir() or scope.is_symlink() or not scope.resolve().is_relative_to(runtime):
            continue
        for child in sorted(scope.iterdir()):
            if child.is_symlink() or not child.resolve().is_relative_to(runtime):
                continue
            stamp = datetime.fromtimestamp(child.stat().st_mtime, timezone.utc)
            if stamp < now - timedelta(days=days):
                result.append({"path": child.relative_to(runtime).as_posix(), "last_modified_utc": stamp.isoformat(),
                               "review_after_days": days, "eligible_for_deletion": False})
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--aggregate-only", action="store_true")
    args = parser.parse_args()
    candidates = inventory(ROOT / "runtime", datetime.now(timezone.utc))
    result = {"mode": "read_only_review", "review_items": len(candidates), "deleted": 0,
              "protected": ["Iceberg references and object files", "HMAC key", "EOD policy",
                            "Kafka checkpoints", "metadata", "active publications and backups"]}
    if not args.aggregate_only:
        result["items"] = candidates
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
