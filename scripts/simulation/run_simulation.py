"""Produce and consume a bounded scenario on the local simulation topic."""

import argparse
import hashlib
import json
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from shopvn.pipelines.simulated_stream import TOPIC
from shopvn.simulation import (
    CHANNEL_SCALE_ORDERS,
    VN,
    channel_events,
    channel_volumes,
    weekly_events,
)

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "--project-name", "shopvn-streaming", "--env-file", ".env",
           "-f", "infra/platform/streaming/compose.yml"]


def execute(profile, seed, anchor, total, *, consume_only=False):
    connectors = ROOT / "runtime/streaming-connectors"
    lock = json.loads((connectors / "checksums.json").read_text(encoding="utf-8"))
    files = sorted(connectors.glob("*.jar"))
    if len(files) != 4 or {p.name for p in files} != set(lock):
        raise ValueError("Run scripts/bootstrap/fetch_stream_connectors.py to prepare the pinned JAR set")
    for file in files:
        with file.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != lock[file.name]:
                raise ValueError(f"Unexpected connector hash: {file.name}")
    jars = ",".join("/workspace/runtime/streaming-connectors/" + p.name for p in files)
    if not consume_only:
        events = channel_events(seed, anchor, total) if profile == "channel" else weekly_events(seed, anchor, exercise=True)
        with tempfile.TemporaryFile() as spool:
            count = 0
            for event in events:
                wire = event["order_id"] + "\t" + json.dumps(event, separators=(",", ":")) + "\n"
                spool.write(wire.encode("utf-8"))
                count += 1
            spool.seek(0)
            subprocess.run([*COMPOSE, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
                            "--bootstrap-server", "kafka:9092", "--topic", TOPIC,
                            "--property", "parse.key=true", "--producer-property", "acks=all",
                            "--producer-property", "compression.type=lz4"],
                           stdin=spool, cwd=ROOT, check=True, timeout=420)
        print(f"Sent {count:,} events to {TOPIC}; draining checkpoint", flush=True)
    subprocess.run([*COMPOSE, "run", "--rm", "--no-deps", "stream", "--master", "local[2]", "--driver-memory", "1g",
                    "--jars", jars, "--conf", "spark.ui.enabled=false", "/workspace/scripts/jobs/simulated_stream_spark.py",
                    "--max-offsets", "30000", "--defer-analytics"], cwd=ROOT, check=True, timeout=720)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=["channel", "weekly"], default="channel")
    parser.add_argument("--orders", type=int, default=CHANNEL_SCALE_ORDERS)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--anchor", help="End date with explicit timezone")
    parser.add_argument("--consume-only", action="store_true", help="Resume from checkpoint without producing")
    args = parser.parse_args()
    anchor = None
    if not args.consume_only:
        try:
            anchor = datetime.fromisoformat(args.anchor)
            if not 0 <= args.seed <= 9_999_999_999 or anchor.utcoffset() is None:
                raise ValueError("Expected bounded seed and an anchor with explicit timezone")
            if args.profile == "channel":
                channel_volumes(args.orders)
                anchor = anchor.astimezone(VN).replace(hour=22, minute=0, second=0, microsecond=0)
            if anchor > datetime.now(timezone.utc):
                raise ValueError("The scenario's final produced timestamp must not be in the future")
        except (TypeError, ValueError) as exc:
            parser.error(f"Pass a valid --seed and --anchor: {exc}")
    execute(args.profile, args.seed, anchor, args.orders, consume_only=args.consume_only)


if __name__ == "__main__":
    main()
