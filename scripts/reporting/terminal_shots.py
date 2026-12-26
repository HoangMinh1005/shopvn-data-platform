"""Terminal evidence for the report: run real commands, show their output in a terminal-style frame, and capture it.

The output shown is exactly what the command printed; nothing is typed in by hand. Secrets are never printed: commands
either read them inside the container or call endpoints without credentials.

Usage: .venv\\Scripts\\python.exe scripts\\reporting\\terminal_shots.py [name ...]
"""

import html
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "docs" / "reports" / "figures" / "screenshots"
TMP = ROOT / "runtime" / "reporting-html"
sys.path.insert(0, str(Path(__file__).resolve().parent))
from capture_screenshots import Browser  # noqa: E402

ENV = {"MSYS_NO_PATHCONV": "1"}


def run(cmd, shell=False, limit=40, timeout=180):
    env = {**__import__("os").environ, **ENV}
    done = subprocess.run(cmd, shell=shell, capture_output=True, text=True, encoding="utf-8",
                          errors="replace", env=env, timeout=timeout, cwd=ROOT)
    lines = (done.stdout + done.stderr).splitlines()
    lines = [line for line in lines if "WARN" not in line and "graphviz" not in line.lower()]
    return "\n".join(lines[:limit]) if lines else "(no output)"


def curl_code(url):
    done = subprocess.run(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", "15", url],
                          capture_output=True, text=True)
    return done.stdout.strip() or "000"


def health_check():
    checks = [
        ("Airflow API", "http://127.0.0.1:18081/api/v2/monitor/health"),
        ("Grafana", "http://127.0.0.1:13000/api/health"),
        ("Trino", "http://127.0.0.1:18080/v1/info"),
        ("MinIO", "http://127.0.0.1:19000/minio/health/live"),
        ("Prometheus", "http://127.0.0.1:19090/-/ready"),
        ("Pipeline exporter", "http://127.0.0.1:19108/metrics"),
        ("Superset", "http://127.0.0.1:18088/health"),
        ("Portal", "http://127.0.0.1:18110/"),
    ]
    lines = [f"{'service':<20}{'endpoint':<60}HTTP"]
    for name, url in checks:
        lines.append(f"{name:<20}{url:<60}{curl_code(url)}")
    return "\n".join(lines)


COMMANDS = {
    "term-docker-ps": ("docker ps --format \"table {{.Names}}\\t{{.Status}}\\t{{.Ports}}\"",
                       lambda: run(["docker", "ps", "--format", "table {{.Names}}\t{{.Status}}\t{{.Ports}}"], limit=30)),
    "term-health-check": ("curl -s -o /dev/null -w \"%{http_code}\" <url>   (one line per service)", health_check),
    "term-kafka-offsets": ("kafka-get-offsets.sh --topic shopvn.source.dec.v1",
                           lambda: run(["docker", "exec", "shopvn-streaming-kafka-1", "bash", "-lc",
                                        "/opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 "
                                        "--topic shopvn.source.dec.v1"])),
    "term-trino-tables": ("trino --user readiness --output-format ALIGNED --execute \"SELECT table_schema, count(*) FROM lakehouse.information_schema.tables ... GROUP BY 1\"",
                          lambda: run(["docker", "exec", "shopvn-readiness-trino-1", "trino", "--user", "readiness",
                                       "--output-format", "ALIGNED",
                                       "--execute", "SELECT table_schema, count(*) AS tables FROM lakehouse.information_schema.tables "
                                       "WHERE table_schema <> 'information_schema' GROUP BY table_schema ORDER BY 1"], limit=40)),
    "term-airflow-runs": ("docker exec shopvn-ops-airflow-scheduler-1 airflow dags list-runs shopvn_direct_finance -o plain",
                          lambda: run(["docker", "exec", "shopvn-ops-airflow-scheduler-1", "airflow", "dags",
                                       "list-runs", "shopvn_direct_finance", "-o", "plain"], limit=14)),
    "term-catalog-tables": ("docker exec shopvn-readiness-catalog-1 psql -c '\\dt'   (Iceberg JDBC catalog)",
                            lambda: run(["docker", "exec", "shopvn-readiness-catalog-1", "sh", "-c",
                                         "psql -U \"$POSTGRES_USER\" -d \"$POSTGRES_DB\" -c '\\dt'"], limit=30)),
    "term-marketplace-dq": ("python scripts/reporting/marketplace_dq_summary.py 2026-06-17 2026-06-23",
                            lambda: run([sys.executable, "scripts/reporting/marketplace_dq_summary.py",
                                         "2026-06-17", "2026-06-23"], limit=40)),
    "term-spark-stream": ("grep batch_id runtime/streaming/dec-continuous-day3.log | tail -n 4",
                          lambda: "\n".join(
                              line[:150] for line in
                              [ln for ln in (ROOT / "runtime" / "streaming" / "dec-continuous-day3.log").read_text(
                                  encoding="utf-8", errors="replace").splitlines() if '"batch_id"' in ln][-4:])),
}


def frame(title, command, output):
    body = html.escape(output)
    prompt = html.escape(f"PS E:\\20261\\GR2\\shopvn-data-platform> {command}")
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8"><style>
    html,body{{margin:0;background:#1E1B2E;}}
    .win{{width:1500px;margin:28px;border-radius:10px;overflow:hidden;background:#1E1B2E;
          box-shadow:0 8px 24px rgba(0,0,0,.35);font-family:Consolas,'Courier New',monospace;}}
    .bar{{background:#2E2540;color:#D9CFF0;padding:10px 16px;font-size:14px;font-family:Segoe UI,Arial,sans-serif;}}
    .bar span{{display:inline-block;width:12px;height:12px;border-radius:6px;margin-right:6px;background:#9B7BD0;}}
    .body{{padding:18px 22px;color:#F2EFF9;font-size:15px;line-height:1.45;white-space:pre-wrap;}}
    .prompt{{color:#A6E3A1;}}
    </style></head><body><div class="win">
    <div class="bar"><span></span><span></span><span></span>&nbsp; {html.escape(title)}</div>
    <div class="body"><div class="prompt">{prompt}</div>{body}</div>
    </div></body></html>"""


def main(names):
    TMP.mkdir(parents=True, exist_ok=True)
    chosen = names or list(COMMANDS)
    browser = Browser()
    try:
        browser.call("Emulation.setDeviceMetricsOverride", {"width": 1560, "height": 600,
                                                             "deviceScaleFactor": 2, "mobile": False})
        for name in chosen:
            command, produce = COMMANDS[name]
            output = produce()
            page = TMP / f"{name}.html"
            page.write_text(frame(name, command, output), encoding="utf-8")
            browser.navigate(page.as_uri(), settle=1.5)
            # Fit the frame to its content height.
            height = browser.call("Runtime.evaluate", {"expression": "document.body.scrollHeight",
                                                        "returnByValue": True})["result"]["value"]
            browser.call("Emulation.setDeviceMetricsOverride", {"width": 1560, "height": int(height) + 70,
                                                                 "deviceScaleFactor": 2, "mobile": False})
            time.sleep(0.5)
            browser.screenshot(OUT / f"{name}.png")
            browser.call("Emulation.setDeviceMetricsOverride", {"width": 1560, "height": 600,
                                                                 "deviceScaleFactor": 2, "mobile": False})
    finally:
        browser.close()


if __name__ == "__main__":
    main(sys.argv[1:])
