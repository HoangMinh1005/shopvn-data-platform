"""Loopback-only read-only analytics portal. SQL is allowlisted; no arbitrary query endpoint."""

import json
import logging
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import BoundedSemaphore, Thread
from urllib.parse import parse_qs, urlsplit

from shopvn.clients.trino import trino_query
from shopvn.portal_cache import PortalCache

ASSETS = Path(__file__).resolve().parent / "portal_assets"
# Ngày đã chạy xong của chiến dịch (ghi bởi runtime/june-run/lib.sh). Biểu đồ xu hướng chỉ hiện đến ngày này.
AS_OF_FILE = Path(__file__).resolve().parents[2] / "runtime" / "june-run" / "as-of.txt"


def as_of_clause(column: str) -> str:
    """SQL condition limiting a daily column to the last day the campaign finished; empty if no file."""
    try:
        text = AS_OF_FILE.read_text(encoding="utf-8").strip()
    except OSError:
        return ""
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return ""
    return f" AND {column} <= DATE '{text}'"


CHANNELS = ("direct_web", "direct_app", "lazada", "shopee", "tiktok")
CARRIERS = ("ghn", "ghtk", "unknown")
AN = "lakehouse.analytics."
COVERAGE = "array_join(array_sort(array_agg(DISTINCT coverage_status)), ', ')"
PARTIAL = ("missing", "checksum_missing", "checksum_mismatch", "retained_unverified",
           "partial_month_no_rank", "not_found_present")
# Each view declares its date and channel columns; the UI cannot supply identifiers.
VIEWS = {
    "finance": ("mart_commerce_finance_daily", "business_date", "channel", "report_type='sales'",
                "business_date,channel,coverage_status,comparable_merchandise,direct_net_customer_amount,partner_reported_net,eligible_orders,units_sold,aov_merchandise,implied_partner_deduction,data_as_of,published_at",
                "business_date DESC,channel", "source"),
    "discounts": ("mart_direct_discount_daily", "business_date", "channel", "TRUE",
                  "business_date,channel,eligible_orders,header_discount_amount,data_as_of,published_at",
                  "business_date DESC,channel", "source"),
    "settlement": ("mart_commerce_finance_daily", "report_date", "channel", "report_type='scheduled_settlement'",
                   "report_date,channel,coverage_status,partner_reported_net,data_as_of,published_at",
                   "report_date DESC,channel", "source"),
    "logistics": ("mart_operations_daily", "order_date", "channel", "TRUE",
                  "order_date,carrier,province,fetch_status,shipment_status,failure_reason,orders,delivered,terminal,failed,returned,late_n,eta_n,redelivery_n,attempt_n,duration_seconds,duration_n,coverage_status,data_as_of,published_at",
                  "order_date DESC,orders DESC,carrier,province,shipment_status,failure_reason,channel", "source"),
    "customers": ("mart_customer_spend_monthly", "business_date", None, "TRUE",
                  "business_date,spend_rank,customer_ref,eligible_orders,spend_proxy,net_customer_amount,data_as_of,published_at",
                  "business_date DESC,spend_rank,customer_ref", "source"),
    "spend-daily": ("mart_customer_spend_daily", "business_date", None, "TRUE",
                    "business_date,count(DISTINCT customer_ref) customers,sum(eligible_orders) eligible_orders,sum(spend_proxy)/nullif(count(DISTINCT customer_ref),0) avg_spend_proxy,max(data_as_of) data_as_of,max(published_at) published_at",
                    "business_date DESC", "source"),
    "spend-monthly": ("mart_customer_spend_monthly", "business_date", None, "TRUE",
                      "business_date,count(DISTINCT customer_ref) customers,sum(eligible_orders) eligible_orders,sum(spend_proxy)/nullif(count(DISTINCT customer_ref),0) avg_spend_proxy,max(data_as_of) data_as_of,max(published_at) published_at",
                      "business_date DESC", "source"),
    "campaigns": ("mart_campaign_daily", "business_date", "channel", "TRUE",
                  "business_date,channel,campaign_id,voucher_code,eligible_orders,eligible_customers,merchandise_amount,header_discount_amount,data_as_of,published_at",
                  "business_date DESC,eligible_orders DESC,campaign_id,voucher_code,channel", "source"),
    "cohorts": ("mart_customer_cohort", "business_date", None, "TRUE",
                "business_date,count(*) customers,count(repeat_within_30_days) repeat_denominator,count_if(repeat_within_30_days) repeat_count,count(inactive_90_days) inactive_denominator,count_if(inactive_90_days) inactive_count,max(observed_through) observed_through,max(data_as_of) data_as_of,max(published_at) published_at",
                "business_date DESC", "source"),
    "loyalty": ("mart_customer_spend_daily", "business_date", None, "TRUE",
                "business_date,loyalty_tier,customer_dimension_match_basis,count(DISTINCT customer_ref) customers,sum(eligible_orders) eligible_orders,sum(spend_proxy)/nullif(count(DISTINCT customer_ref),0) avg_spend_proxy,max(data_as_of) data_as_of,max(published_at) published_at",
                "business_date DESC,loyalty_tier,customer_dimension_match_basis", "source"),
    "loyalty-history": ("mart_loyalty_observed_history", "business_date", None, "TRUE",
                        "business_date,customer_ref,loyalty_tier,valid_from,valid_to,is_current,coverage_status",
                        "business_date DESC,customer_ref,valid_from DESC", "source"),
    "quality": ("mart_source_anomalies_daily", "business_date", "channel", "TRUE",
                "business_date,channel,zero_shipping_without_freeship,excess_discount,zero_quantity_lines,data_as_of,published_at",
                "business_date DESC,channel", "source"),
    "data-quality": ("mart_commerce_finance_daily", "business_date", "channel", "report_type='sales'",
                     "business_date,channel,coverage_status,eligible_orders,data_as_of,published_at",
                     "business_date DESC,channel", "source"),
    "price-watch": ("mart_catalog_price_watch", "business_date", None, "TRUE",
                     "business_date,product_id,product_name,category,base_price,cost_price,is_loss_making_catalog,coverage_status,data_as_of,published_at",
                     "business_date DESC,is_loss_making_catalog DESC NULLS LAST,product_id", "source"),
    "products": ("mart_product_rank_monthly", "business_date", "channel", "TRUE",
                 "business_date,channel,category,product_id,product_name,units_sold,best_sales_rank,slow_sales_rank,coverage_status,verified_days,data_as_of,published_at",
                 "business_date DESC,best_sales_rank NULLS LAST,channel,product_id", "source"),
    "product-sales": ("mart_product_sales_daily", "business_date", "channel", "TRUE",
                      "business_date,channel,category,product_id,product_name,units_sold,merchandise_amount,below_cost_lines,below_cost_units,cost_observed_lines,item_discount_amount,margin_proxy,coverage_status,data_as_of,published_at",
                      "business_date DESC,units_sold DESC NULLS LAST,channel,product_id", "source"),
    "ratings": ("mart_rating_category_channel_daily", "business_date", "channel", "TRUE",
                "business_date,channel,category,review_count,avg_rating,coverage_status,data_as_of,published_at",
                "business_date DESC,review_count DESC,channel,category", "source"),
    "inventory": ("mart_inventory_availability", "business_date", None, "TRUE",
                  "business_date,product_id,stock_qty,days_of_stock,days_of_stock_status,sell_through,sell_through_status,stock_observed_at,published_at",
                  "business_date DESC,stock_qty DESC,product_id", "source"),
    "streaming": ("lakehouse.simulated_analytics.mart_simulated_orders_daily_dec", "business_date", None, "TRUE",
                  "business_date,completed_orders,simulated_units,simulated_merchandise_vnd,coverage_status,data_as_of,published_at",
                  "business_date DESC", "simulation"),
    "customer-overview": ("mart_customer_spend_daily", "business_date", None, "TRUE",
                          "business_date,loyalty_tier,count(DISTINCT customer_ref) customers,sum(spend_proxy) spend_proxy",
                          "business_date DESC,loyalty_tier", "source"),
    "product-overview": ("mart_product_sales_daily", "business_date", "channel", "TRUE",
                         "product_id,category,sum(units_sold) units_sold,sum(below_cost_units) below_cost_units,sum(merchandise_amount) merchandise_amount,sum(margin_proxy) margin_proxy",
                         "below_cost_units DESC,product_id", "source"),
    "eod": ("mart_inventory_eod_daily", "business_date", None, "TRUE",
            "business_date,product_id,warehouse_id,stock_qty,capture_lag_seconds,policy_version,data_as_of,published_at,coverage_status",
            "business_date DESC,product_id,warehouse_id", "source"),
}
SUMMARY = {
    "finance": "sum(direct_net_customer_amount),sum(partner_reported_net),sum(eligible_orders)",
    "settlement": f"sum(partner_reported_net),count(partner_reported_net),{COVERAGE}",
    "discounts": "sum(header_discount_amount),sum(eligible_orders)",
    "logistics": "sum(orders),sum(delivered),sum(terminal),sum(late_n),sum(eta_n),sum(redelivery_n),sum(attempt_n),sum(duration_seconds),sum(duration_n),sum(returned)",
    "inventory": "sum(stock_qty),count(days_of_stock),count(sell_through)",
    "streaming": "sum(completed_orders),sum(simulated_units),sum(simulated_merchandise_vnd)",
    "customer-overview": "count(DISTINCT customer_ref),sum(spend_proxy),sum(eligible_orders)",
    "product-overview": ("sum(units_sold),sum(merchandise_amount),100*sum(below_cost_lines)/nullif(sum(cost_observed_lines),0),"
                         "count(DISTINCT CASE WHEN below_cost_lines > 0 THEN product_id END)"),
    "data-quality": "count_if(coverage_status='missing'),count_if(coverage_status='checksum_mismatch'),count_if(coverage_status='verified'),count_if(coverage_status='verified_snapshot')",
}
LABELS = {
    "finance": ("Doanh thu direct", "Đối soát sàn", "Số đơn"),
    "settlement": ("Đối soát dự kiến", "Số ngày có dữ liệu", "Đầy đủ dữ liệu"),
    "discounts": ("Giảm giá trên đơn (₫)", "Số đơn"),
    "logistics": ("Đơn trong kỳ", "Giao thành công", "Đơn đã kết thúc giao", "Giao trễ", "Có ngày dự kiến",
                  "Phải giao lại", "Có số lần giao", "Tổng thời gian giao (giây)", "Có thời gian hợp lệ", "Đơn hoàn về"),
    "inventory": ("Lần ghi nhận tồn", "Sản phẩm có dự báo tồn", "Sản phẩm có tỷ lệ bán ra"),
    "data-quality": ("Thiếu file", "File không khớp", "Đã xác minh", "Đã đối soát"),
    "streaming": ("Đơn hoàn tất", "Sản lượng", "Tiền hàng (₫)"),
    "customer-overview": ("Khách có đơn", "Chi tiêu ước tính (₫)", "Số đơn đủ điều kiện", "Top 10% khách chiếm (%) chi tiêu"),
    "product-overview": ("Sản lượng", "Tiền hàng (₫)", "Dòng bán dưới giá vốn (%)", "Sản phẩm có dòng bán dưới giá vốn"),
}
# Daily trend series per page: (clock column, ((measure column, label), ...)). Measures are summed per day.
TRENDS = {
    "finance": ("business_date", (("direct_net_customer_amount", "Doanh thu direct (sau hoàn tiền)"),
                                  ("partner_reported_net", "Đối soát sàn (sàn báo cáo)"))),
    "streaming": ("business_date", (("completed_orders", "Đơn đã giao"),)),
    "customer-overview": ("business_date", (("spend_proxy", "Chi tiêu ước tính (₫)"),)),
    "product-overview": ("business_date", (("merchandise_amount", "Tiền hàng (₫)"),)),
    "logistics": ("order_date", (("ghn", "GHN (%)"), ("ghtk", "GHTK (%)"))),
    "discounts": ("business_date", (("header_discount_amount", "Giảm giá trên đơn"),)),
    "campaigns": ("business_date", (("eligible_orders", "Số đơn"),
                                    ("header_discount_amount", "Giảm giá trên đơn"))),
    "spend-daily": ("business_date", (("eligible_orders", "Số đơn"),)),
    "quality": ("business_date", (("zero_shipping_without_freeship", "Phí vận chuyển 0 đồng, không miễn phí"),
                                  ("excess_discount", "Giảm giá vượt mức"),
                                  ("zero_quantity_lines", "Dòng số lượng 0"))),
}
GATE = BoundedSemaphore(4)
WARM_GATE = BoundedSemaphore(2)
PARTS = ThreadPoolExecutor(max_workers=6, thread_name_prefix="portal-query")
REVALIDATION = ThreadPoolExecutor(max_workers=2, thread_name_prefix="portal-revalidation")
CACHE = PortalCache()
LIVE_TTL = 5  # seconds; streaming snapshots older than this are reloaded on the next poll
LOG = logging.getLogger(__name__)
PRIMARY = ("finance", "data-quality", "logistics", "customers", "products", "inventory")
ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")


def query(sql):
    return trino_query(sql, user="superset_reader", poll_interval=0.025, timeout=8)


def one(params, key, default=None):
    values = params.get(key, [])
    if len(values) > 1:
        raise ValueError("Mỗi bộ lọc chỉ nhận một giá trị.")
    return values[0] if values else default


def day(value):
    if not isinstance(value, str) or not ISO_DATE.fullmatch(value):
        raise ValueError("Ngày không hợp lệ.")
    return date.fromisoformat(value)


def dataset(name, params, execute=query):
    if name not in VIEWS:
        raise ValueError("Không tìm thấy báo cáo này.")
    if set(params) - {"start", "end", "channel", "carrier", "page"}:
        raise ValueError("Bộ lọc không áp dụng cho báo cáo này.")
    table, clock, group, guard, columns, order, origin = VIEWS[name]
    table = table if table.startswith("lakehouse.") else AN + table
    channel = one(params, "channel", "all")
    if channel not in ("all", *CHANNELS):
        raise ValueError("Kênh bán không hợp lệ.")
    if group is None and channel != "all":
        raise ValueError("Báo cáo này không lọc theo kênh.")
    carrier = one(params, "carrier", "all")
    if carrier not in ("all", *CARRIERS) or (name != "logistics" and carrier != "all"):
        raise ValueError("Đơn vị vận chuyển không hợp lệ cho báo cáo này.")
    page = int(one(params, "page", "1"))
    if not 1 <= page <= 2000:
        raise ValueError("Số trang vượt giới hạn.")
    start, end = one(params, "start"), one(params, "end")
    if start is None and end is None:
        bounds = execute(f"SELECT min({clock}),max({clock}) FROM {table} WHERE {guard}")[0]
        if bounds[1] is not None:
            end = day(bounds[1])
            start = max(day(bounds[0]), end - timedelta(days=29))
            if name == "inventory":
                start = end
        else:
            start = end = datetime.now(timezone(timedelta(hours=7))).date()
    else:
        start, end = day(start), day(end)
    if not 0 <= (end - start).days <= 366:
        raise ValueError("Khoảng ngày không hợp lệ hoặc vượt 367 ngày.")
    if name == "inventory" and start != end:
        raise ValueError("Tồn kho chỉ xem theo một ngày, không cộng qua các ngày.")
    where = f"{guard} AND {clock} BETWEEN DATE '{start}' AND DATE '{end}'"
    if channel != "all":
        value = channel.removeprefix("direct_") if name in {"logistics", "campaigns", "quality", "ratings", "discounts"} else channel
        where += f" AND {group}='{value}'"
    if carrier != "all":
        where += f" AND carrier='{carrier}'"
    group_by = {"customer-overview": "GROUP BY business_date,loyalty_tier",
                "product-overview": "GROUP BY product_id,category",
                "cohorts": "GROUP BY business_date",
                "spend-daily": "GROUP BY business_date",
                "spend-monthly": "GROUP BY business_date",
                "loyalty": "GROUP BY business_date,loyalty_tier,customer_dimension_match_basis"}.get(name, "")
    heading = {
        "customer-overview": "business_date,loyalty_tier,customers,spend_proxy",
        "product-overview": "product_id,category,units_sold,below_cost_units,merchandise_amount,margin_proxy",
        "cohorts": "business_date,customers,repeat_denominator,repeat_count,inactive_denominator,inactive_count,observed_through,data_as_of,published_at",
        "loyalty": "business_date,loyalty_tier,customer_dimension_match_basis,customers,eligible_orders,avg_spend_proxy,data_as_of,published_at",
        "spend-daily": "business_date,customers,eligible_orders,avg_spend_proxy,data_as_of,published_at",
        "spend-monthly": "business_date,customers,eligible_orders,avg_spend_proxy,data_as_of,published_at",
    }.get(name, columns)
    statements = {"rows": f"SELECT {columns} FROM {table} WHERE {where} {group_by} ORDER BY {order} OFFSET {(page-1)*25} LIMIT 26"}
    if name in SUMMARY:
        statements["summary"] = f"SELECT {SUMMARY[name]} FROM {table} WHERE {where}"
    if name in TRENDS and TRENDS[name][0] == clock:
        measures = TRENDS[name][1]
        statements["trend"] = (f"SELECT {clock}," + ",".join(f"sum({column})" for column, _ in measures) +
                               f" FROM {table} WHERE {where} GROUP BY {clock} ORDER BY {clock}")
    if name == "finance":
        # Compare merchandise only. Direct net and marketplace net are different measures.
        statements["chart"] = (f"SELECT channel,sum(comparable_merchandise),count(comparable_merchandise),count(*) "
                               f"FROM {table} WHERE {where} GROUP BY channel ORDER BY channel")
        # Daily trend, two separate measures (never summed together): direct FIN02 and marketplace FIN05.
        statements["trend"] = (f"SELECT business_date,sum(direct_net_customer_amount),sum(partner_reported_net) "
                               f"FROM {table} WHERE {where}{as_of_clause('business_date')} "
                               "GROUP BY business_date ORDER BY business_date")
    if name == "streaming":
        # Kafka pipeline stage counts across the whole streaming run (not filtered by date).
        statements["flow"] = ("SELECT kafka_offsets,accepted_events,rejected_events,duplicate_events,completed_orders "
                              "FROM lakehouse.simulated_analytics.stream_flow_run_dec ORDER BY published_at DESC LIMIT 1")
    if name == "customer-overview":
        statements["group"] = ("SELECT loyalty_tier,sum(spend_proxy),count(DISTINCT customer_ref),count(DISTINCT customer_ref) "
                               f"FROM {table} WHERE {where} GROUP BY loyalty_tier ORDER BY sum(spend_proxy) DESC")
        statements["concentration"] = (
            "SELECT 100*sum(CASE WHEN r <= n*0.1 THEN s END)/nullif(sum(s),0) FROM ("
            f"SELECT s, row_number() OVER (ORDER BY s DESC) r, count(*) OVER () n FROM (SELECT customer_ref, sum(spend_proxy) s "
            f"FROM {table} WHERE {where} GROUP BY customer_ref))")
    if name == "logistics":
        # Delivery success by carrier per day (share of finished shipments), and failure reasons.
        rate = "sum(CASE WHEN carrier='{c}' THEN delivered END)*100.0/nullif(sum(CASE WHEN carrier='{c}' THEN terminal END),0)"
        statements["trend"] = (f"SELECT order_date,{rate.format(c='ghn')},{rate.format(c='ghtk')} "
                               f"FROM {table} WHERE {where} GROUP BY order_date ORDER BY order_date")
        statements["carriers"] = (f"SELECT carrier,sum(delivered)*100.0/nullif(sum(terminal),0),sum(terminal),sum(delivered) "
                                  f"FROM {table} WHERE {where} AND carrier IN ('ghn','ghtk') GROUP BY carrier ORDER BY carrier")
        statements["reasons"] = (f"SELECT failure_reason,sum(orders) FROM {table} WHERE {where} "
                                 "AND failure_reason IS NOT NULL AND failure_reason <> 'not_applicable' GROUP BY failure_reason ORDER BY sum(orders) DESC")
    if name == "finance":
        statements["partner"] = (f"SELECT channel,sum(partner_reported_net),count(partner_reported_net),count(*) FROM {table} "
                                 f"WHERE {where} AND channel IN ('shopee','lazada','tiktok') GROUP BY channel ORDER BY sum(partner_reported_net) DESC")
    if name == "product-overview":
        statements["group"] = ("SELECT category,sum(merchandise_amount),count(DISTINCT product_id),count(DISTINCT product_id) "
                               f"FROM {table} WHERE {where} GROUP BY category ORDER BY sum(merchandise_amount) DESC")
    if name in {"products", "product-sales", "logistics"}:
        flags = ",".join(f"'{status}'" for status in PARTIAL)
        statements["coverage"] = (f"SELECT DISTINCT coverage_status FROM {table} WHERE {where} "
                                  f"AND coverage_status IN ({flags}) ORDER BY coverage_status")
    results = (dict(zip(statements, PARTS.map(execute, statements.values()), strict=True)) if execute is query
               else {key: execute(sql) for key, sql in statements.items()})
    rows = results["rows"]
    values = list(results["summary"][0]) if "summary" in results else []
    if "concentration" in results:
        values.append(results["concentration"][0][0])
    flow = []
    if "flow" in results:
        read, silver, rejected, duplicate, orders = (int(x or 0) for x in results["flow"][0])
        flow = [["Sự kiện nhận vào", read], ["Bản lặp đã loại", duplicate],
                ["Sự kiện bị từ chối", rejected], ["Sự kiện hợp lệ", silver],
                ["Đơn hoàn tất", orders]]
    return dict(view=name, origin=origin, start=str(start), end=str(end), channel=channel, carrier=carrier,
                channel_filter=group is not None, page=page, columns=heading.split(","), rows=rows[:25],
                has_next=len(rows) > 25, summary=list(zip(LABELS.get(name, ()), values, strict=True)),
                chart=results.get("group") or results.get("chart", []), trend=results.get("trend", []), flow=flow,
                partner=results.get("partner", []), reasons=results.get("reasons", []), carriers=results.get("carriers", []),
                trend_labels=[label for _, label in TRENDS.get(name, ("", ()))[1]], coverage=[row[0] for row in results.get("coverage", [])])


def cached_view(name, params, *, refresh=False):
    # Normalize default filters so the default date reset and navigation share a key.
    defaults = {"channel": ["all"], "carrier": ["all"], "page": ["1"]}
    key = (name, tuple(sorted((k, tuple(v)) for k, v in params.items() if defaults.get(k) != v)))

    def load():
        slots = WARM_GATE if refresh else GATE
        if not slots.acquire(timeout=2):
            raise RuntimeError("Portal query slots occupied")
        try:
            return dataset(name, params)
        finally:
            slots.release()

    # The streaming page is polled by the browser: keep its snapshot short-lived and reload it inline,
    # so each poll returns the newest batch instead of the previous one with a "stale" warning.
    live = name == "streaming"
    enqueue = None if refresh or live else REVALIDATION.submit
    return CACHE.get(key, load, refresh=refresh, enqueue=enqueue, ttl=LIVE_TTL if live else None)


def warm_views():
    names = (*PRIMARY, *(name for name in VIEWS if name not in PRIMARY))

    def warm(name):
        if CACHE.age((name, ())) < 95:
            return
        try:
            cached_view(name, {}, refresh=True)
        except (OSError, RuntimeError, KeyError, ValueError) as exc:
            LOG.warning("Portal warmup %s: %s", name, type(exc).__name__)

    with ThreadPoolExecutor(max_workers=2) as pool:
        while True:
            list(pool.map(warm, names))
            time.sleep(25)


class Handler(BaseHTTPRequestHandler):
    def deliver(self, status, payload, content_type, *, cache_status=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
        if cache_status:
            self.send_header("X-ShopVN-Cache", cache_status)
        try:
            self.end_headers()
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass  # The browser can cancel when switching analytical views.

    def json(self, status, value, **metadata):
        self.deliver(status, json.dumps(value, ensure_ascii=False).encode(), "application/json; charset=utf-8", **metadata)

    def do_GET(self):
        if self.headers.get("Host", "").split(":")[0] not in ("127.0.0.1", "localhost"):
            return self.json(403, {"error": "Chỉ truy cập được từ mạng nội bộ."})
        if len(self.path) > 1000:
            return self.json(414, {"error": "Đường dẫn quá dài."})
        url = urlsplit(self.path)
        resources = {"/": ("index.html", "text/html"), "/app.css": ("app.css", "text/css"),
                     "/app.js": ("app.js", "text/javascript")}
        if url.path in resources:
            filename, mime = resources[url.path]
            return self.deliver(200, (ASSETS / filename).read_bytes(), mime + "; charset=utf-8")
        if url.path == "/health":
            return self.json(200, {"status": "up", "scope": "http_process_only"})
        if not url.path.startswith("/api/view/"):
            return self.json(404, {"error": "Không tìm thấy chức năng."})
        try:
            name = url.path.rsplit("/", 1)[1]
            params = parse_qs(url.query, keep_blank_values=True, max_num_fields=8)
            entry, state = cached_view(name, params)
            result = {**entry.value, "cache": {"stale": state == "stale",
                      "loaded_at": datetime.fromtimestamp(entry.loaded_unix, timezone.utc).isoformat()}}
            return self.json(200, result, cache_status=state)
        except ValueError as exc:
            return self.json(400, {"error": str(exc)})
        except (OSError, RuntimeError, KeyError):
            return self.json(503, {"error": "Chưa tải được dữ liệu. Vui lòng thử lại sau ít phút."})

    def do_POST(self):
        return self.json(405, {"error": "Báo cáo chỉ đọc."})

    def log_message(self, format, *args):
        return


def main():
    port = int(os.getenv("SHOPVN_PORTAL_PORT", "18110"))
    print(f"ShopVN portal: http://127.0.0.1:{port}", flush=True)
    with ThreadingHTTPServer(("127.0.0.1", port), Handler) as server:
        Thread(target=warm_views, name="portal-warmup", daemon=True).start()
        server.serve_forever()


if __name__ == "__main__":
    main()
