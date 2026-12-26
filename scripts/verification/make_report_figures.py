"""Render the GR2 report figures from exported evidence (read-only inputs, PNG outputs).

Inputs: docs/verification/fin05-source-drift.json, docs/reports/figures/data-*.csv
Outputs: docs/reports/figures/*.png
Requires matplotlib (see requirements-charts.txt). Run from the repository root.
"""

import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
FIG = ROOT / "docs/reports/figures"
DRIFT = ROOT / "docs/verification/fin05-source-drift.json"
BLUE, ORANGE, GREY = "#1f77b4", "#ff7f0e", "#7f7f7f"


def save(fig, name):
    fig.tight_layout()
    fig.savefig(FIG / name, dpi=150)
    plt.close(fig)
    print("wrote", (FIG / name).relative_to(ROOT))


def fin05_partner_comparison(drift):
    s2 = drift["s2_recorded_partner_reported_net"]
    now = drift["current_reported_net_by_partner"]
    partners = ["lazada", "shopee", "tiktok"]
    old = [int(s2[p]["reported_net"].split(".")[0]) / 1e9 for p in partners]
    new = [int(now[p].split(".")[0]) / 1e9 for p in partners]
    fig, ax = plt.subplots(figsize=(7, 4))
    x = range(len(partners))
    ax.bar([i - 0.2 for i in x], old, 0.4, label="S2 recorded (06/2026)", color=GREY)
    ax.bar([i + 0.2 for i in x], new, 0.4, label="Current source (rerun 21/12/2026)", color=BLUE)
    for i, (o, n) in enumerate(zip(old, new)):
        ax.text(i + 0.2, n + 3, f"+{n - o:.2f} bn", ha="center", fontsize=9, color=BLUE)
    ax.set_xticks(list(x), [p.capitalize() for p in partners])
    ax.set_ylabel("FIN05 reported net, billion VND")
    ax.set_title("FIN05 by partner: recorded S2 vs current source")
    ax.legend(frameon=False)
    ax.spines[["top", "right"]].set_visible(False)
    save(fig, "fin05-partner-comparison.png")


def source_drift_scatter(drift):
    # Per-file sizes come from the profiling record and the current capture manifest.
    profile = {
        f["filename"]: f
        for f in json.loads((ROOT / "docs/profiling/observed-profile.json").read_text("utf-8"))["sftp"]["files"]
    }
    manifests = sorted((ROOT / "runtime/marketplace/landing").glob("*/manifest.json"))
    capture = max((json.loads(m.read_text("utf-8")) for m in manifests), key=lambda m: m["observed_at"])
    rel = []
    for f in capture["files"]:
        p = profile.get(f["filename"], {})
        if "bytes" in p and "bytes" in f and p["bytes"]:
            rel.append(100.0 * (f["bytes"] - p["bytes"]) / p["bytes"])
    fig, ax = plt.subplots(figsize=(6, 3.8))
    ax.hist(rel, bins=30, color=BLUE, edgecolor="white")
    ax.axvline(0, color=GREY, linestyle="--", linewidth=1)
    ax.set_xlabel("size change per file, % (now vs profiling)")
    ax.set_ylabel("files")
    ax.set_title(
        f"Same row count, different bytes: {drift['files_with_same_byte_size']}/{drift['files_compared']} sizes equal"
    )
    ax.spines[["top", "right"]].set_visible(False)
    save(fig, "source-drift-bytes.png")


def inventory_timestamps():
    rows = list(csv.reader((FIG / "data-inventory-txn-timestamps.csv").read_text("utf-8").splitlines()))
    labels = [r[0][11:19] for r in rows]
    counts = [int(r[1]) for r in rows]
    fig, ax = plt.subplots(figsize=(6, 3.5))
    ax.bar(labels, counts, color=ORANGE, width=0.5)
    for i, c in enumerate(counts):
        ax.text(i, c + 4000, f"{c:,}", ha="center", fontsize=9)
    ax.set_title("inventory_transactions by created_at second (06/08/2026)")
    ax.set_ylabel("rows")
    ax.set_xlabel("time, UTC")
    ax.spines[["top", "right"]].set_visible(False)
    save(fig, "inventory-timestamps.png")


def pipeline_overview():
    """Left-to-right data flow, batch and streaming lanes; labels match docs/architecture/pipeline-diagrams.md."""
    fig, ax = plt.subplots(figsize=(13, 8.0))
    ax.set_xlim(0, 13)
    ax.set_ylim(-0.75, 7.4)
    ax.axis("off")

    def box(x, y, w, h, title, lines=(), color="#ffffff", edge="#444444", dashed=False, icon=""):
        from matplotlib.patches import FancyBboxPatch
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.04,rounding_size=0.12",
                                    linewidth=1.2, edgecolor=edge, facecolor=color,
                                    linestyle="--" if dashed else "-"))
        shift = 0.12 if icon else 0.0
        if icon:
            ax.text(x + 0.14, y + h - 0.2, icon, ha="left", va="top", fontsize=13, color=edge)
        ax.text(x + w / 2 + shift, y + h - 0.25, title, ha="center", va="top", fontsize=9.5, weight="bold")
        for i, line in enumerate(lines):
            ax.text(x + w / 2, y + h - 0.58 - 0.26 * i, line, ha="center", va="top", fontsize=7.8)

    def arrow(x1, y1, x2, y2, label="", dashed=False):
        ax.annotate("", xy=(x2, y2), xytext=(x1, y1),
                    arrowprops=dict(arrowstyle="-|>", color="#333333", lw=1.1,
                                    linestyle="--" if dashed else "-"))
        if label:
            ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.12, label, ha="center", fontsize=7.2, color="#333333")

    for x, t in [(0.3, "Nguồn (chỉ đọc)"), (3.0, "Airflow · điều phối"), (5.6, "Spark · xử lý"),
                 (8.1, "Cổng đối soát + DQ"), (9.7, "Lakehouse trên MinIO"), (11.5, "Truy cập")]:
        ax.text(x + 0.9, 7.1, t, ha="center", fontsize=9.2, color="#555555", style="italic")

    # Batch sources
    box(0.3, 5.2, 2.2, 1.4, "PostgreSQL", ["9 bảng · orders, inventory…"], "#eaf2fb", icon="⛁")
    box(0.3, 3.6, 2.2, 1.3, "SFTP", ["CSV + MD5 · 3 đối tác", "theo ngày"], "#eaf2fb", icon="⇅")
    box(0.3, 2.1, 2.2, 1.3, "Logistics API", ["vận đơn · ≤50 ID/lô", "429 / timeout → retry"], "#eaf2fb", icon="⇄")
    # Streaming source
    box(0.3, 0.3, 2.2, 1.4, "Simulator → Kafka", ["topic simulated.orders.v1", "chỉ trong mạng Docker"],
        "#f3f0fa", "#6a4c9c", dashed=True, icon="✱")

    orch = [("inventory", "00:00"), ("direct_finance", "03:00"), ("marketplace", "04:00"),
            ("logistics", "05:00"), ("subject_marts", "06:30")]
    for i, (name, hour) in enumerate(orch):
        box(3.0, 5.85 - i * 0.92, 2.2, 0.76, name, [f"lịch {hour} hằng ngày (giờ VN)"], "#fff4e6", "#b35900", icon="◷")

    box(5.6, 2.1, 2.2, 3.6, "Transform theo lớp",
        ["Bronze: giữ nguyên nguồn", "Silver: chuẩn hóa", "tiền: DECIMAL(20,2)", "Gold: mart, SCD2"], "#eef7ee", "#2d7d2d", icon="⚡")
    box(5.6, 0.3, 2.2, 1.4, "Structured Streaming", ["Kafka → Bronze → Silver", "microbatch, checkpoint"], "#f3f0fa", "#6a4c9c", icon="≋")

    box(8.1, 2.1, 1.4, 3.6, "Đối soát", ["so với Trino", "snapshot đã ghim", "so với nguồn", "DQ: null, trùng,", "âm, số dòng"],
        "#fdeeee", "#a33", icon="⚖")

    box(9.7, 4.7, 1.7, 1.4, "Certified mart", ["analytics.*", "chỉ ghi khi đạt"], "#eef7ee", "#2d7d2d", icon="✔")
    box(9.7, 2.6, 1.7, 1.5, "Candidate / audit", ["quarantine, ops", "giữ để điều tra"], "#f5f5f5", "#777777", icon="▤")
    box(9.7, 0.3, 1.7, 1.4, "simulated_*", ["tách riêng, mô phỏng"], "#f3f0fa", "#6a4c9c", dashed=True, icon="◎")

    box(11.5, 4.7, 1.35, 1.2, "Trino", ["allowlist"], "#eaf2fb", icon="⊞")
    box(11.5, 3.1, 1.35, 1.2, "Superset", ["BI · :18088"], "#eaf2fb", icon="▥")
    box(11.5, 1.5, 1.35, 1.2, "Portal", [":18110"], "#eaf2fb", icon="⌂")
    box(11.5, 0.0, 1.35, 1.2, "Grafana", ["vận hành"], "#eaf2fb", icon="◔")

    # Batch flow
    arrow(2.5, 5.9, 3.0, 6.2)
    arrow(2.5, 5.9, 3.0, 4.9)
    arrow(2.5, 4.2, 3.0, 4.5)
    arrow(2.5, 2.75, 3.0, 3.9)
    arrow(5.2, 5.3, 5.6, 4.6)
    arrow(5.2, 3.2, 5.6, 3.6)
    arrow(7.8, 3.9, 8.1, 3.9)
    arrow(9.5, 4.5, 9.7, 5.2, "passed")
    arrow(9.5, 3.2, 9.7, 3.2, "", dashed=True)
    arrow(11.4, 5.3, 11.5, 5.3)
    arrow(12.2, 4.7, 12.2, 4.3, "SQL")
    arrow(12.2, 3.1, 12.2, 2.7, "")
    # Streaming flow (separate lane)
    arrow(2.5, 1.0, 5.6, 1.0, "Spark")
    arrow(7.8, 1.0, 9.7, 1.0, "tách riêng", dashed=True)
    # Audit line to Grafana
    arrow(5.2, 2.2, 11.5, 0.6, "", dashed=True)
    ax.text(10.0, 2.25, "audit → Prometheus → Grafana", fontsize=7.2, ha="center", color="#333333")

    ax.text(6.5, -0.5, "Nét đứt: nhánh lỗi (giữ bản cũ), giám sát, hoặc luồng mô phỏng tách riêng khỏi số liệu thật.",
            ha="center", fontsize=8.2, color="#444444")
    save(fig, "pipeline-overview.png")


def main():
    FIG.mkdir(parents=True, exist_ok=True)
    drift = json.loads(DRIFT.read_text("utf-8"))
    fin05_partner_comparison(drift)
    source_drift_scatter(drift)
    inventory_timestamps()
    pipeline_overview()


if __name__ == "__main__":
    main()
