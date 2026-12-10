"""Verify the demo batch on Kafka, replay the same events, and compare official snapshots."""

import json
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

from shopvn.clients.trino import trino_query as query
from shopvn.contracts.simulated_orders import parse

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "--project-name", "shopvn-streaming", "--env-file", ".env",
           "-f", "infra/platform/streaming/compose.yml"]
RUNTIME = ROOT / "runtime/streaming/orders-v1"
PUBLISHED = ("analytics.mart_fin02_daily", "analytics.mart_commerce_finance_daily",
             "analytics.current_stock", "analytics.mart_inventory_availability")


def version(table):
    schema, name = table.split(".")
    return query(f'SELECT snapshot_id FROM lakehouse.{schema}."{name}$history" ORDER BY made_current_at DESC LIMIT 1')[0][0]


def stats():
    rows = query("SELECT count(*),sum(completed_orders),sum(simulated_merchandise_vnd),min(data_origin) "
                 "FROM lakehouse.simulated_analytics.mart_simulated_orders_daily")
    assert rows[0][-1] == "simulated"
    return rows[0]


def stream(label):
    jars = ",".join("/workspace/runtime/streaming-connectors/" + p.name for p in sorted((ROOT / "runtime/streaming-connectors").glob("*.jar")))
    if len(jars.split(",")) != 4:
        raise RuntimeError("Fetch the exact four connector jars first")
    cmd = [*COMPOSE, "run", "--rm", "--no-deps", "stream", "--master", "local[2]", "--driver-memory", "1g",
           "--jars", jars, "--conf", "spark.ui.enabled=false", "/workspace/scripts/jobs/simulated_stream_spark.py"]
    with (RUNTIME / f"{label}.log").open("wb") as log:
        subprocess.run(cmd, cwd=ROOT, check=True, stdout=log, stderr=subprocess.STDOUT, timeout=360)


def main():
    initial = json.loads((RUNTIME / "metrics.json").read_text())
    current = stats()
    before = {t: version(t) for t in PUBLISHED}
    sim_snapshot = version("simulated_analytics.mart_simulated_orders_daily")
    stream("restart-no-new-input")
    assert version("simulated_analytics.mart_simulated_orders_daily") == sim_snapshot
    assert stats() == current
    synthetic = subprocess.check_output([sys.executable, "scripts/simulation/simulate_orders.py", "--seed", "20261127",
                                         "--orders", "100", "--rate", "120", "--anchor", "2026-11-27T12:00:00+07:00", "--exercise"], cwd=ROOT)
    # Replay twice with byte-exact keys. The interactive shell may have added a BOM
    # to the original first key; a valid copy can fill that quarantined offset's event.
    subprocess.run([*COMPOSE, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
                    "--bootstrap-server", "kafka:9092", "--topic", "shopvn.simulated.orders.v1",
                    "--property", "parse.key=true", "--producer-property", "acks=all"], input=synthetic * 2,
                   cwd=ROOT, check=True, timeout=60)
    stream("duplicate-replay")
    after = json.loads((RUNTIME / "metrics.json").read_text())
    variants = defaultdict(dict)
    for line in synthetic.splitlines():
        event = parse(line.split(b"\t", 1)[1])
        variants[event["event_id"]][event["payload_sha256"]] = event
    conflicts = {e["order_id"] for payloads in variants.values() if len(payloads) > 1 for e in payloads.values()}
    completed = [e for payloads in variants.values() if len(payloads) == 1 for e in payloads.values()
                 if e["status"] == "completed" and e["order_id"] not in conflicts]
    assert after["offsets"] == initial["offsets"] + 604
    assert after["accepted"] == sum(len(v) == 1 for v in variants.values())
    assert after["conflict_ids"] == initial["conflict_ids"]
    assert current[1:3] == [len(completed), sum(e["amount_vnd"] for e in completed)]
    assert after["duplicates"] > initial["duplicates"] and stats() == current
    assert {t: version(t) for t in PUBLISHED} == before
    result = {"status": "passed", "before": initial, "after": after, "no_input_restart_unchanged": True,
              "official_snapshot_ids_before_and_after": before, "trino_simulated_totals": current}
    (RUNTIME / "verification.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
