"""Draw the Silver and Gold data-organisation figures for the report (PNG, English labels).

Structure follows the deployed tables in the lakehouse (Trino, 24 December 2026). Row counts are the
snapshot taken on that day and are written into the figures as text; rerun the count queries if the data changes.
Outputs: docs/reports/figures/silver-layers.png and docs/reports/figures/gold-star-schema.png
Requires matplotlib (see requirements-charts.txt). Run from the repository root.
"""

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyBboxPatch  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
FIG = ROOT / "docs/reports/figures"
W = 7.0  # inches; placed at about the text width in the report

FACT = ("#eaf2fb", "#1f4e79")
DIM = ("#eef7ee", "#2d7d2d")
PLANNED = ("#f5f5f5", "#777777")
SILVER = ("#f2f5f9", "#4a6b8a")
LINK = "#8a8a8a"
HEAD = "#555555"
LINE_STEP = 0.125  # inches between body lines
GAP = 0.16  # inches between boxes in one column


def box_h(n_lines):
    return 0.32 + LINE_STEP * n_lines


class Canvas:
    def __init__(self, height):
        self.H = height
        self.fig = plt.figure(figsize=(W, height))
        self.ax = self.fig.add_axes([0, 0, 1, 1])
        self.ax.set_xlim(0, W)
        self.ax.set_ylim(0, height)
        self.ax.axis("off")

    def y(self, top):
        """Convert a distance from the top edge (inches) to the axes y coordinate."""
        return self.H - top

    def box(self, x, top, w, h, title, lines, colors, dashed=False, title_size=7.2, body_size=6.2):
        fill, edge = colors
        self.ax.add_patch(FancyBboxPatch(
            (x, self.y(top + h)), w, h, boxstyle="round,pad=0,rounding_size=0.06",
            linewidth=0.9, edgecolor=edge, facecolor=fill, linestyle="--" if dashed else "-", zorder=2))
        self.ax.text(x + 0.08, self.y(top + 0.07), title, ha="left", va="top",
                     fontsize=title_size, weight="bold", color="#1a1a1a", zorder=3)
        for i, line in enumerate(lines):
            self.ax.text(x + 0.08, self.y(top + 0.27 + LINE_STEP * i), line, ha="left", va="top",
                         fontsize=body_size, color="#222222", zorder=3)

    def line(self, x1, t1, x2, t2, dashed=False):
        self.ax.plot([x1, x2], [self.y(t1), self.y(t2)], color=LINK, linewidth=0.8, zorder=1,
                     linestyle="--" if dashed else "-")

    def text(self, x, top, s, size=6.2, ha="left", color="#222222", weight="normal", style="normal"):
        self.ax.text(x, self.y(top), s, ha=ha, va="top", fontsize=size, color=color,
                     weight=weight, style=style, zorder=3)

    def save(self, name):
        self.fig.savefig(FIG / name, dpi=200)
        plt.close(self.fig)
        print("wrote", (FIG / name).relative_to(ROOT))


# ---------------------------------------------------------------- Gold star schema

FACTS = [
    # key, rows, lines, planned
    ("fact_order", "211,806", [
        "one row per direct order",
        "keys: order_date_key, customer_key,",
        "channel_key; voucher_code (natural key)",
        "measure: net_customer_amount",
    ], False),
    ("fact_sales_line", "496,981", [
        "one row per direct item or marketplace line",
        "keys: order_date_key, scheduled_settlement_date_key,",
        "product_key, customer_key, channel_key",
        "customer_key = 0 for marketplace lines",
    ], False),
    ("fact_return", "4,215", [
        "one row per return request",
        "keys: order_date_key, customer_key, channel_key",
        "measure: refunded_order_amount",
    ], False),
    ("fact_shipment", "141,760", [
        "one row per successful shipment fetch",
        "keys: carrier_key, geography_key",
        "order_date is a DATE, not a date key",
    ], False),
    ("fact_product_review", "41,226", [
        "one row per direct review",
        "natural keys: product_id, order_id",
        "measure: rating",
    ], False),
    ("fact_inventory_transaction", "439,722", [
        "one row per stock movement",
        "natural keys: product_id, warehouse_id, order_id",
        "measure: qty_change; type: reserve, release,",
        "sold, restock",
    ], False),
    ("fact_inventory_daily_snapshot", "planned", [
        "not created: no accepted end-of-day capture yet",
        "keys: snapshot_date_key, product_key, warehouse_key",
        "measure: stock_qty, observed_at",
    ], True),
]

# Left column: dimensions that join to facts through a key.
LEFT_DIMS = [
    ("dim_date", "40", ["one row per date in the data", "date_key (YYYYMMDD), full_date"], ["fact_order", "fact_sales_line", "fact_return"]),
    ("dim_customer", "50,001", ["one row per customer version", "customer_key, customer_ref",
                                "loyalty_tier, gender, customer_city", "SCD2 on observed time"],
     ["fact_order", "fact_sales_line", "fact_return"]),
    ("dim_channel", "6", ["channel_key, channel_code", "channel_group", "direct or marketplace"],
     ["fact_order", "fact_sales_line", "fact_return"]),
    ("dim_voucher", "200", ["voucher_code (natural key,", "no surrogate key)", "type, value, max_usage"],
     ["fact_order"]),
]

# Right column: dimensions for product, logistics and warehouse.
RIGHT_DIMS = [
    ("dim_product", "2,001", ["one row per product version", "product_key, product_id, sku",
                              "category, brand, base/cost price", "SCD2 on observed time"], ["fact_sales_line"]),
    ("dim_carrier", "2", ["carrier_key (hash), carrier"], ["fact_shipment"]),
    ("dim_geography", "50", ["geography_key (hash)", "province, district"], ["fact_shipment"]),
    ("dim_warehouse", "2", ["warehouse_key, warehouse_id", "used only by the planned snapshot"],
     ["fact_inventory_daily_snapshot"]),
]


def gold_star_schema():
    col_l, w_l = 0.08, 1.62
    col_f, w_f = 2.25, 2.55
    col_r, w_r = 5.30, 1.62
    top0 = 0.5

    # facts: stacked in the centre
    fact_pos = {}
    t = top0
    for key, rows, lines, planned in FACTS:
        h = box_h(len(lines))
        fact_pos[key] = (t, h)
        t += h + GAP
    fact_bottom = t - GAP

    # left dimensions: stacked from the top
    left_pos = {}
    t = top0
    for name, rows, lines, _ in LEFT_DIMS:
        h = box_h(len(lines))
        left_pos[name] = (t, h)
        t += h + GAP + 0.1

    # right dimensions: product aligned with fact_sales_line, the rest stacked below it
    right_pos = {}
    t_prod, h_prod = fact_pos["fact_sales_line"][0] + fact_pos["fact_sales_line"][1] / 2, box_h(4)
    right_pos["dim_product"] = (t_prod - h_prod / 2, h_prod)
    t = t_prod - h_prod / 2 + h_prod + GAP + 0.1
    for name, rows, lines, _ in RIGHT_DIMS[1:3]:
        h = box_h(len(lines))
        right_pos[name] = (t, h)
        t += h + GAP
    h_wh = box_h(2)
    wh_top = max(fact_pos["fact_inventory_daily_snapshot"][0] + fact_pos["fact_inventory_daily_snapshot"][1] / 2 - h_wh / 2, t)
    right_pos["dim_warehouse"] = (wh_top, h_wh)

    bottom = max(fact_bottom, max(t + h for t, h in left_pos.values()),
                 wh_top + h_wh)
    height = bottom + 0.95
    c = Canvas(height)

    # column headers
    c.text(col_l + w_l / 2, 0.18, "DIMENSIONS", size=7.4, ha="center", color=HEAD, weight="bold")
    c.text(col_f + w_f / 2, 0.18, "FACT TABLES", size=7.4, ha="center", color=HEAD, weight="bold")
    c.text(col_r + w_r / 2, 0.18, "DIMENSIONS", size=7.4, ha="center", color=HEAD, weight="bold")

    # links first (drawn behind the boxes)
    for name, rows, lines, facts in LEFT_DIMS:
        dt, dh = left_pos[name]
        for f in facts:
            ft, fh = fact_pos[f]
            c.line(col_l + w_l, dt + dh / 2, col_f, ft + fh / 2)
    for name, rows, lines, facts in RIGHT_DIMS:
        dt, dh = right_pos[name]
        for f in facts:
            ft, fh = fact_pos[f]
            planned = f == "fact_inventory_daily_snapshot"
            c.line(col_r, dt + dh / 2, col_f + w_f, ft + fh / 2, dashed=planned)

    # boxes
    for key, rows, lines, planned in FACTS:
        t, h = fact_pos[key]
        title = f"{key}   {rows} rows" if not planned else f"{key}   (planned)"
        c.box(col_f, t, w_f, h, title, lines, PLANNED if planned else FACT, dashed=planned)
    for name, rows, lines, _ in LEFT_DIMS:
        t, h = left_pos[name]
        c.box(col_l, t, w_l, h, f"{name}   {rows}", lines, DIM, title_size=6.9, body_size=6.0)
    for name, rows, lines, _ in RIGHT_DIMS:
        t, h = right_pos[name]
        c.box(col_r, t, w_r, h, f"{name}   {rows}", lines, DIM, title_size=6.9, body_size=6.0)

    foot = [
        "Line: the fact holds the key that joins it to the dimension. Dashed: planned, not created.",
        "SCD2: a new version is kept when an observed attribute changes. SK = surrogate key; key 0 = unknown member.",
        "Row counts: Trino, 24 December 2026 (fact_order matches the Silver direct orders; sales lines = direct items + marketplace lines).",
    ]
    for i, s in enumerate(foot):
        c.text(0.08, bottom + 0.3 + 0.16 * i, s, size=6.0, color="#444444")
    c.save("gold-star-schema.png")


# ---------------------------------------------------------------- Silver layers

SILVER_GRID = [
    [
        ("silver.direct_customers", "50,000", ["customer_id, loyalty_tier, gender,", "city, source_record_hash",
                                               "feeds: dim_customer"]),
        ("silver.direct_products", "2,000", ["product_id, sku, name, category,", "subcategory, brand,",
                                             "base_price, cost_price, is_active", "feeds: dim_product"]),
        ("silver.direct_vouchers", "200", ["voucher_code, type, value,", "min_order_value, max_discount,",
                                           "valid_from, valid_to, max_usage", "feeds: dim_voucher"]),
    ],
    [
        ("silver.direct_orders", "211,806", ["order_id, customer_id, voucher_code,", "channel, order_date, status,",
                                             "subtotal, shipping_fee, discount_amount,", "total_amount, payment_method",
                                             "feeds: fact_order, dim_date"]),
        ("silver.direct_order_items", "444,142", ["item_id, order_id, product_id, quantity,",
                                                  "unit_price, discount_per_item,", "total_price",
                                                  "feeds: fact_sales_line"]),
        ("silver.direct_returns", "4,215", ["return_id, order_id, status, reason,", "refund_amount, created_at",
                                            "feeds: fact_return"]),
    ],
    [
        ("silver.direct_product_reviews", "41,226", ["review_id, order_id, product_id,", "customer_id, rating,",
                                                     "created_at, dq_status", "feeds: fact_product_review"]),
        ("silver.direct_inventory", "2,000", ["product_id, warehouse_id, stock_qty,", "last_updated",
                                              "feeds: dim_warehouse, planned snapshot"]),
        ("silver.direct_inventory_transactions", "439,722", ["txn_id, product_id, order_id, type,",
                                                             "qty_change, created_at, warehouse_id,",
                                                             "business_time_reliable",
                                                             "feeds: fact_inventory_transaction"]),
    ],
]

SILVER_WIDE = [
    ("silver.logistics_order_coverage", "167,353", [
        "order_id, order_date, channel, carrier, status,", "recipient_province, recipient_district,",
        "fetch_status, failure_reason, shipped_at,", "actual_delivery_date, delivery_attempts, observed_at",
        "not_found fetches (25,593 rows) stay in Silver only",
        "feeds: fact_shipment (successful fetches), dim_carrier, dim_geography",
    ]),
    ("silver.marketplace_sales_line", "52,839", [
        "external_order_id, shopvn_product_id, seller_sku, partner,",
        "order_date, quantity_sold, sale_price, platform_discount,",
        "commission_rate, net_revenue, settlement_date, status,",
        "file_version_id, formula_delta_vnd, is_sales_eligible",
        "feeds: fact_sales_line (marketplace rows), dim_date",
    ]),
]


def silver_layers():
    cols_x = [0.08, 2.50, 4.92]
    w = 2.0
    top = 0.2
    grid_rows = []
    t = top + 0.25  # group header for the PostgreSQL block sits above the grid
    for row in SILVER_GRID:
        h = max(box_h(len(lines) + 1) for _, _, lines in row)  # +1 for the "rows:" line
        grid_rows.append((t, h))
        t += h + GAP
    t += 0.2
    wide_top = t + 0.25
    wide_h = max(box_h(len(lines) + 1) for _, _, lines in SILVER_WIDE)
    t = wide_top + wide_h
    height = t + 0.95
    c = Canvas(height)

    c.text(0.08, top, "Silver tables fed by PostgreSQL, direct channel (through Bronze): 9 tables", size=7.4,
           color=HEAD, weight="bold", style="italic")
    for (row_t, row_h), row in zip(grid_rows, SILVER_GRID):
        for x, (title, rows, lines) in zip(cols_x, row):
            c.box(x, row_t, w, row_h, title.replace("silver.", ""), [f"rows: {rows}"] + lines, SILVER,
                  title_size=6.9, body_size=6.0)

    c.text(0.08, wide_top - 0.25, "Silver tables fed by the Logistics API and marketplace partner files (SFTP)", size=7.4,
           color=HEAD, weight="bold", style="italic")
    for x, (title, rows, lines) in zip([0.08, 3.57], SILVER_WIDE):
        c.box(x, wide_top, 3.35, wide_h, title.replace("silver.", ""), [f"rows: {rows}"] + lines, SILVER,
              title_size=6.9, body_size=6.0)

    foot = [
        "Every Silver table keeps source_record_hash and snapshot_id, so each row traces back to its capture.",
        "Silver types and statuses are normalised here; Gold joins these tables to the dimensions named in each box.",
        "Row counts: Trino, 24 December 2026. Direct order items (444,142) + marketplace lines (52,839) = fact_sales_line (496,981).",
    ]
    for i, s in enumerate(foot):
        c.text(0.08, t + 0.3 + 0.16 * i, s, size=6.0, color="#444444")
    c.save("silver-layers.png")


def main():
    FIG.mkdir(parents=True, exist_ok=True)
    silver_layers()
    gold_star_schema()


if __name__ == "__main__":
    main()
