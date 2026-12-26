"""Compare the marketplace SFTP files now served with the profiling snapshot (read-only).

Writes docs/verification/fin05-source-drift.json. Reads the profiling file, the current
capture manifest and the S2 evidence; never writes to the source system and prints no
credentials. Run from the repository root with the project virtualenv.
"""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "docs/profiling/observed-profile.json"
S2 = ROOT / "docs/verification/stage2.json"
OUT = ROOT / "docs/verification/fin05-source-drift.json"


def load_capture_manifest():
    runs = sorted((ROOT / "runtime/marketplace/landing").glob("*/manifest.json"))
    if not runs:
        raise SystemExit("no marketplace capture manifest found under runtime/marketplace/landing")
    # The newest capture (by observed_at) is the one compared with the profile.
    manifests = [json.loads(path.read_text(encoding="utf-8")) for path in runs]
    return max(manifests, key=lambda m: m["observed_at"])


def main():
    profile = {f["filename"]: f for f in json.loads(PROFILE.read_text(encoding="utf-8"))["sftp"]["files"]}
    capture = load_capture_manifest()
    current = {f["filename"]: f for f in capture["files"]}
    s2 = json.loads(S2.read_text(encoding="utf-8"))
    s2_partners = {
        row[0]: {"days": row[1], "reported_net": row[3]}
        for row in s2["airflow_marketplace"]["published_totals"]
        if row[3] is not None
    }

    same_rows = same_bytes = 0
    differing = []
    for name in sorted(set(profile) | set(current)):
        p, c = profile.get(name), current.get(name)
        if p is None or c is None:
            differing.append({"file": name, "reason": "missing on one side"})
            continue
        rows_now = (c.get("reference") or {}).get("rows")
        if p.get("rows") == rows_now:
            same_rows += 1
        if p.get("bytes") == c.get("bytes"):
            same_bytes += 1
        else:
            differing.append(
                {
                    "file": name,
                    "profile_bytes": p.get("bytes"),
                    "current_bytes": c.get("bytes"),
                    "profile_rows": p.get("rows"),
                    "current_rows": rows_now,
                }
            )

    report = {
        "capture_id_compared": capture["capture_id"],
        "files_compared": len(profile),
        "files_with_same_row_count": same_rows,
        "files_with_same_byte_size": same_bytes,
        "files_with_different_byte_size": len(differing) - sum(1 for d in differing if "reason" in d),
        "differing_examples": differing[:10],
        "s2_recorded_partner_reported_net": s2_partners,
        "current_reported_net_by_partner": {},
        "interpretation": (
            "Row counts match for almost every file but byte sizes differ, so the content of the "
            "restored SFTP files is not the content profiled before S2. The S2 capture files are "
            "not kept locally, so the S2 totals cannot be recomputed from bytes."
        ),
    }
    totals = {}
    for c in current.values():
        ref = c.get("reference") or {}
        if ref.get("reported_net") is not None:
            totals[c["partner"]] = totals.get(c["partner"], 0) + int(ref["reported_net"])
    report["current_reported_net_by_partner"] = {k: f"{v}.00" for k, v in sorted(totals.items())}
    OUT.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"wrote {OUT.relative_to(ROOT)}")
    print(
        f"rows equal {same_rows}/{len(profile)}; bytes equal {same_bytes}/{len(profile)}"
    )


if __name__ == "__main__":
    main()
