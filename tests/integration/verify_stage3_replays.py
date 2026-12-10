"""Run three isolated Spark processes on one stored S3 capture; test blocked publication."""

import argparse
import json
import subprocess
from pathlib import Path

from shopvn.clients.trino import trino_query


def snapshot():
    return trino_query('SELECT snapshot_id FROM lakehouse.analytics."mart_operations_daily$history" '
                       'ORDER BY made_current_at DESC LIMIT 1')[0][0]


def verify(path):
    runtime_path = "/workspace/" + path.as_posix().strip("/")
    if path.is_absolute() or not path.is_relative_to("runtime") or ".." in path.parts:
        raise ValueError("Capture path must be a repo-relative path under runtime")
    command = ["docker", "compose", "--project-name", "shopvn-readiness", "--env-file", ".env",
               "-f", "infra/platform/spike/compose.yml", "run", "--rm", "--no-deps", "spark", "--master", "local[2]",
               "--driver-memory", "1g", "--conf", "spark.ui.enabled=false", "/workspace/scripts/jobs/logistics_spark.py", runtime_path]
    before = snapshot()
    replays = []
    for i in range(3):
        with (path / f"replay-{i+1}.log").open("wb") as out:
            subprocess.run(command, check=True, stdout=out, stderr=subprocess.STDOUT, timeout=180)
        replays.append(json.loads((path / "validation.json").read_text()))
    assert replays[0] == replays[1] == replays[2]
    blocked_log = path / "blocked-publication.log"
    with blocked_log.open("wb") as out:
        bad = subprocess.run(command + ["--publish", "--force-failure"], stdout=out, stderr=subprocess.STDOUT,
                             timeout=180)
    assert bad.returncode and "Operations candidate failed independent reconciliation" in blocked_log.read_text(encoding="utf-8")
    after = snapshot()
    assert before == after
    state = {"status": "passed", "replays": len(replays), "validation": replays[0],
             "certified_snapshot_before_and_after": before, "forced_failure_blocks_publish": True}
    (path / "replay-verification.json").write_text(json.dumps(state, indent=2), encoding="utf-8")
    print(json.dumps(state))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    verify(cli.parse_args().folder)
