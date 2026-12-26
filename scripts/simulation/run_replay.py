"""Streaming simulation driven by real source orders, on the real clock.

For each real date (Vietnam time) the orders of the June day with the same day of month are released at
the clock time they carry, so the day fills up as it passes (21:45 shows what the day has had until 21:45).
The stream keeps one topic and one checkpoint across days; the Spark job loads every ~90 s while it runs.
Scope "dec": its own topic and tables, separate from the bounded scenario and the batch marts.
"""

import argparse
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "--project-name", "shopvn-streaming", "--env-file", ".env",
           "-f", "infra/platform/streaming/compose.yml"]
SCOPE = "dec"
TOPIC = f"shopvn.source.{SCOPE}.v1"
VN = timezone(timedelta(hours=7))
JARS = ",".join("/workspace/runtime/streaming-connectors/" + name for name in (
    "commons-pool2-2.11.1.jar", "kafka-clients-3.4.1.jar", "spark-sql-kafka-0-10_2.12-3.5.9.jar",
    "spark-token-provider-kafka-0-10_2.12-3.5.9.jar"))


def now_vn():
    return datetime.now(VN)


def wait_until(moment):
    seconds = (moment - now_vn()).total_seconds()
    if seconds > 0:
        print(f"[{time.strftime('%H:%M:%S')}] waiting until {moment:%d/%m %H:%M} (VN)", flush=True)
        time.sleep(seconds)


def load(label, attempts=240):
    """One Spark load. The shared writer lock is the arbiter: when another writer holds it, wait and retry."""
    for attempt in range(1, attempts + 1):
        print(f"[{time.strftime('%H:%M:%S')}] loading {label} (try {attempt})", flush=True)
        done = subprocess.run([*COMPOSE, "run", "--rm", "--no-deps", "stream", "--master", "local[2]", "--driver-memory", "1g",
                               "--jars", JARS, "--conf", "spark.ui.enabled=false",
                               "/workspace/scripts/jobs/simulated_stream_spark.py", "--max-offsets", "30000", "--scope", SCOPE,
                               "--kind", "replay"], cwd=ROOT, timeout=1200)
        if done.returncode == 0:
            return
        print(f"[{time.strftime('%H:%M:%S')}] load failed (writer busy or error); retry in 60 s", flush=True)
        time.sleep(60)
    raise SystemExit(f"load '{label}' failed after {attempts} tries")


def run_day(today, skip_before="", load_enabled=True):
    june_day = today.day
    day = f"2026-06-{june_day:02d}"
    print(f"[{time.strftime('%H:%M:%S')}] day {today:%d/%m}: releasing June {june_day:02d} orders on the clock", flush=True)
    generator = subprocess.Popen(
        [sys.executable, "scripts/simulation/replay_source_orders.py", "--start", day, "--end", day,
         "--target-month", str(today.month), "--clock"] + (["--skip-before", skip_before] if skip_before else []),
        cwd=ROOT, stdout=subprocess.PIPE, text=True, encoding="utf-8")
    producer = subprocess.Popen(
        [*COMPOSE, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server", "kafka:9092",
         "--topic", TOPIC, "--property", "parse.key=true", "--producer-property", "acks=all"],
        cwd=ROOT, stdin=generator.stdout, text=True)
    generator.stdout.close()
    last = time.monotonic()
    while producer.poll() is None:
        if load_enabled and time.monotonic() - last >= 90:
            load(f"{today:%d/%m} so far")
            last = time.monotonic()
        time.sleep(5)
    generator.wait()
    if producer.returncode != 0 or generator.returncode != 0:
        raise SystemExit(f"producer {producer.returncode}, generator {generator.returncode}")
    if load_enabled:
        load(f"{today:%d/%m} final")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--days", type=int, default=1, help="number of real days to run, starting today")
    cli.add_argument("--skip-before", default="", help="HH:MM for today: orders before it were produced earlier")
    cli.add_argument("--no-load", action="store_true",
                     help="only produce to Kafka; a separate continuous Spark stream loads the topic")
    args = cli.parse_args()
    subprocess.run([*COMPOSE, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092",
                    "--create", "--if-not-exists", "--topic", TOPIC, "--partitions", "2", "--replication-factor", "1"],
                   cwd=ROOT, check=True, timeout=120)
    first = now_vn().date()
    for offset in range(args.days):
        today = first + timedelta(days=offset)
        wait_until(datetime.combine(today, datetime.min.time(), tzinfo=VN))
        run_day(today, args.skip_before if offset == 0 else "", load_enabled=not args.no_load)
    print(f"[{time.strftime('%H:%M:%S')}] done", flush=True)


if __name__ == "__main__":
    main()
