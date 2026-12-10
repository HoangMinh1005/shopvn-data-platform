"""Assert deterministic subject marts on the same pinned refs, without touching published tables."""

import argparse
import json
import subprocess
from pathlib import Path

from shopvn.clients.trino import trino_query


def snapshot(table):
    return trino_query(f'SELECT snapshot_id FROM lakehouse.analytics."{table}$history" '
                       'ORDER BY made_current_at DESC LIMIT 1')[0][0]


def verify(path):
    if path.is_absolute() or not path.is_relative_to("runtime") or ".." in path.parts:
        raise ValueError("Release path must be repo-relative under runtime")
    report = json.loads((path / "result.json").read_text(encoding="utf-8"))
    assert report["status"] == "published"
    before = {table: snapshot(table) for table in report["rows"]}
    command = ["docker", "compose", "--project-name", "shopvn-readiness", "--env-file", ".env",
               "-f", "infra/platform/spike/compose.yml", "run", "--rm", "--no-deps", "spark", "--master", "local[2]",
               "--driver-memory", "1g", "--conf", "spark.ui.enabled=false", "/workspace/scripts/jobs/subject_marts_spark.py"]
    candidates = []
    for n in range(1, 4):
        base = path / f"replay-{n}"
        with (path / f"replay-{n}.log").open("wb") as out:
            subprocess.run(command + ["/workspace/" + base.as_posix()], check=True, stdout=out,
                           stderr=subprocess.STDOUT, timeout=300)
        actual = json.loads((base / "result.json").read_text(encoding="utf-8"))
        assert actual["status"] == "validated" and actual["rows"] == report["rows"]
        assert actual["input_snapshots"] == report["input_snapshots"]
        candidates.append(actual)
    assert {table: snapshot(table) for table in report["rows"]} == before
    state = {"status": "passed", "replays": len(candidates), "counts": report["rows"],
             "certified_snapshot_ids_before_and_after": before}
    (path / "replay-verification.json").write_text(json.dumps(state, indent=2), encoding="utf-8")
    print(json.dumps(state))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    verify(parser.parse_args().folder)
