"""Rehearse checkout deployment and synthetic Iceberg backup/restore into separate volumes."""

import argparse
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys
import time
from pathlib import Path

from run_lakehouse_spike import wait_http

from shopvn.clients.trino import trino_query

ROOT = Path(__file__).resolve().parents[2]
PORT = "http://127.0.0.1:28080"
PROBE = "SELECT count(*),CAST(sum(amount) AS VARCHAR),count(distinct line_id) FROM lakehouse.readiness.sales_probe"
SPEC = ROOT / "infra/platform/spike"


def run(project, *args, stdin=None, stdout=None, timeout=600):
    return subprocess.run(["docker", "compose", "--project-name", project,
                           "-f", str(SPEC / "compose.yml"), "-f", str(SPEC / "compose.acceptance.yml"), *args],
                          cwd=ROOT, input=stdin, stdout=stdout, check=True, timeout=timeout)


def start(project):
    run(project, "up", "-d", "catalog", "minio", "trino")
    wait_http("http://127.0.0.1:29000/minio/health/live")
    wait_http(PORT + "/v1/info")


def build(project):
    subprocess.run([sys.executable, str(ROOT / "scripts/bootstrap/fetch_spike_artifacts.py")],
                   cwd=ROOT, check=True, timeout=900)
    lock = json.loads((SPEC / "verified-lock.json").read_text(encoding="utf-8"))
    pinned = {**lock["jar_sha256"], "minio-source.tar.gz": lock["minio_source_archive_sha256"]}
    for filename, digest in pinned.items():
        with (ROOT / "runtime/spike-build" / filename).open("rb") as artifact:
            if hashlib.file_digest(artifact, "sha256").hexdigest() != digest:
                raise ValueError(f"Build artifact does not match the verified lock: {filename}")
    run(project, "build", "minio", "spark", timeout=1200)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stamp", required=True, help="Unique test ID of 6–16 lowercase letters or digits")
    parser.add_argument("--restore", action="store_true")
    parser.add_argument("--build", action="store_true", help="Fetch, verify and rebuild the core images")
    parser.add_argument("--load", action="store_true", help="Run a bounded 6,300 / 18,900-row synthetic core probe")
    args = parser.parse_args()
    if not re.fullmatch("[a-z0-9]{6,16}", args.stamp):
        parser.error("Invalid test ID")
    project = "shopvn-s7check-" + args.stamp
    restored = "shopvn-s7restore-" + args.stamp
    out = ROOT / "runtime/s7/isolated" / args.stamp
    out.mkdir(parents=True, exist_ok=False)
    names = subprocess.check_output(["docker", "volume", "ls", "--format", "{{.Name}}"], text=True).splitlines()
    if any(n.startswith((project + "_", restored + "_")) for n in names):
        raise RuntimeError("Test volume already exists; choose a new stamp")
    # Only synthetic data is backed up by this rehearsal. Fresh, in-memory-only test credentials.
    for name in ("SPIKE_DB_PASSWORD", "SPIKE_MINIO_PASSWORD"):
        os.environ[name] = secrets.token_hex(24)
    os.environ.update(SPIKE_MINIO_USER="drilladmin", TRINO_URL=PORT)
    metrics = {"source_project": project, "scope": "isolated synthetic Iceberg probe", "replays": []}
    started = time.monotonic()
    try:
        if args.build:
            build(project)
        start(project)
        for i in range(3):
            begin = time.monotonic()
            with (out / f"replay-{i + 1}.log").open("wb") as log:
                run(project, "run", "--rm", "--no-deps", "spark", "--master", "local[2]", "--driver-memory", "768m",
                    "--conf", "spark.ui.enabled=false", "/workspace/scripts/jobs/spike_spark.py", stdout=log)
            result = trino_query(PROBE)
            assert result == [[2, "325.00", 2]]
            metrics["replays"].append({"seconds": round(time.monotonic() - begin, 2), "result": result})
        if args.load:
            with (out / "load.log").open("wb") as log:
                run(project, "run", "--rm", "--no-deps", "spark", "--master", "local[2]", "--driver-memory", "768m",
                    "--conf", "spark.ui.enabled=false", "/workspace/scripts/jobs/s7_load_spark.py", stdout=log)
            payload = next(line.removeprefix("S7_LOAD=") for line in (out / "load.log").read_text().splitlines()
                           if line.startswith("S7_LOAD="))
            metrics["bounded_load"] = json.loads(payload)
            for result in metrics["bounded_load"]:
                start_query = time.monotonic()
                name = result["profile"]
                rows = trino_query("SELECT count(*),count(DISTINCT id),cast(sum(amount) AS varchar) "
                                   f"FROM lakehouse.readiness.load_{name}")
                assert rows == [[result["rows"], result["distinct"], result["amount"]]]
                result["trino_read_seconds"] = round(time.monotonic() - start_query, 2)
        if args.restore:
            with (out / "catalog.sql.backup").open("wb") as target:
                run(project, "exec", "-T", "catalog", "pg_dump", "--no-owner", "--no-privileges",
                    "-U", "iceberg", "-d", "iceberg_catalog", stdout=target)
            # No Spark writers run on the isolated project; stop its readers/object store
            # before archiving the fixture volume. The real stack is never stopped.
            run(project, "stop", "trino", "minio")
            fixture_volume = project + "_object-data"
            restore_volume = restored + "_object-data"
            alpine = "alpine:3.22@sha256:5291449c3df73caf6ed85e649dec1b9e818b39a5d8c871e97afc13e9cd5e8fa8"
            with (out / "objects.tar").open("wb") as target:
                subprocess.run(["docker", "run", "--rm", "-v", fixture_volume + ":/objects:ro",
                                alpine, "tar", "-C", "/objects", "-cf", "-", "."],
                               stdout=target, check=True, timeout=90)
            try:
                run(restored, "up", "-d", "--wait", "catalog")
                run(restored, "create", "minio")
                run(restored, "exec", "-T", "catalog", "psql", "-v", "ON_ERROR_STOP=1", "-U", "iceberg", "-d", "iceberg_catalog",
                    stdin=(out / "catalog.sql.backup").read_bytes())
                subprocess.run(["docker", "run", "--rm", "-i", "-v", restore_volume + ":/objects", alpine,
                                "tar", "-C", "/objects", "-xf", "-"],
                               input=(out / "objects.tar").read_bytes(), check=True, timeout=90)
                start(restored)
                assert trino_query(PROBE) == metrics["replays"][0]["result"]
                metrics["restore"] = {"project": restored, "count_sum_identity_match": True,
                                      "parts": ["Iceberg JDBC catalog", "MinIO fixture volume"]}
            finally:
                run(restored, "stop", "trino", "minio", "catalog")
        metrics.update(status="passed", seconds=round(time.monotonic() - started, 2))
    except Exception:
        metrics.update(status="failed", seconds=round(time.monotonic() - started, 2))
        raise
    finally:
        (out / "verification.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
        run(project, "stop", "trino", "minio", "catalog")
    print(json.dumps(metrics), flush=True)


if __name__ == "__main__":
    main()
