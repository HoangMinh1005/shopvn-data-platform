"""Export aggregate evidence only. No source rows, credentials or dashboard connection exports."""

import argparse
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logistics", type=Path)
    parser.add_argument("subject", type=Path)
    args = parser.parse_args()
    with urllib.request.urlopen("http://127.0.0.1:19108/api/status", timeout=5) as response:
        ops = json.load(response)["logistics"]
    s3 = read(args.logistics / "replay-verification.json")
    s4 = read(args.subject / "replay-verification.json")
    s5 = read(Path("runtime/streaming/orders-v1/verification.json"))
    s6 = read(Path("runtime/superset/verification.json"))
    assert all(x["status"] == "passed" for x in (s3, s4, s5, s6))
    assert ops["status"] == "success" and ops["capture_sha256"] == s3["validation"]["capture_sha256"]
    assert len(s6["dashboards"]) == 5 and sum(map(len, s6["dashboards"].values())) == 16
    assert len(s4["counts"]) == 9 and s4["replays"] == 3 and s3["replays"] == 3
    manifest = read(args.logistics / "manifest.json")
    stats = {}
    for batch in manifest["batches"]:
        for status in batch["attempts"]:
            key = str(status)
            stats[key] = stats.get(key, 0) + 1
    report = {
        "status": "local_implementation_and_scoped_verification",
        "verified_at_utc": datetime.now(timezone.utc).isoformat(),
        "s3": {"airflow_dag": ops["dag_run_id"], "cohort": [manifest["start"], manifest["end"]],
               "request_attempt_codes": stats, **s3},
        "s4": {**s4, "input_snapshot_ids": read(args.subject / "result.json")["input_snapshots"],
               "finance_reconciled_vnd": s6["direct_fin02_vnd"]},
        "s5": {**s5, "connector_sha256": read(Path("runtime/streaming-connectors/checksums.json"))},
        "s6": s6,
        "remaining": ["Independent S2 and S3–S6 review",
                      "Logistics full-month execution beyond the validated full-day cohort",
                      "OPS07 scope and source limitations, including insufficient inventory and customer history",
                      "Superset browser UX and non-admin viewer acceptance beyond API smoke checks",
                      "S7: integration/load/restore/retention hardening and final MVP acceptance"],
    }
    target = Path("docs/verification/stages3-6.json")
    target.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print("Wrote", target)


if __name__ == "__main__":
    main()
