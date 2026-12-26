"""Show the data-quality state of marketplace captures next to the Airflow state, for the dates the report cites.

Read-only. Reads the landing manifests (runtime/marketplace/landing/<capture_id>/manifest.json) and the campaign
results log, so the report can show both what Airflow recorded and what the data check found.

Usage: .venv\\Scripts\\python.exe scripts\\reporting\\marketplace_dq_summary.py 2026-06-17 2026-06-23
"""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LANDING = ROOT / "runtime" / "marketplace" / "landing"
RESULTS = ROOT / "runtime" / "june-run" / "RESULTS.log"


def partner_line(manifest):
    parts = []
    for f in sorted(manifest.get("files", []), key=lambda f: f["partner"]):
        state = f["state"]
        if state == "verified":
            detail = "verified"
        elif state == "checksum_mismatch":
            detail = f"checksum_mismatch (md5 {f['md5'][:8]} != expected {f['expected_md5'][:8]})"
        else:
            detail = state
        parts.append(f"{f['partner']}={detail}")
    return "  ".join(parts) or "(no files)"


def main(days):
    print("CAPTURES (data check)")
    print(f"{'business_date':<14}{'capture':<10}{'observed_at (UTC)':<21}partner states")
    for path in sorted(LANDING.glob("*/manifest.json")):
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if manifest.get("start") not in days:
            continue
        observed = str(manifest.get("observed_at", ""))[:19].replace("T", " ")
        print(f"{manifest['start']:<14}{path.parent.name[:8]:<10}{observed:<21}{partner_line(manifest)}")
    print()
    print("AIRFLOW RUNS (campaign results log)")
    for line in RESULTS.read_text(encoding="utf-8").splitlines():
        if "shopvn_marketplace_finance" in line and any(f" {day} " in line for day in days):
            print(line)


if __name__ == "__main__":
    main(sys.argv[1:])
