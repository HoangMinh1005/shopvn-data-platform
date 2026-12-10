"""Loopback-only read-only analytics portal. SQL is allowlisted; no arbitrary query endpoint."""

import json
import os
import re
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import BoundedSemaphore
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen

from shopvn.clients.trino import trino_query

ASSETS = Path(__file__).resolve().parent / "portal_assets"
CHANNELS = ("direct_web", "direct_app", "lazada", "shopee", "tiktok")
CARRIERS = ("ghn", "ghtk", "unknown")
AN = "lakehouse.analytics."
COVERAGE = "array_join(array_sort(array_agg(DISTINCT coverage_status)), ', ')"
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
    "eod": ("mart_inventory_eod_daily", "business_date", None, "TRUE",
            "business_date,product_id,warehouse_id,stock_qty,capture_lag_seconds,policy_version,data_as_of,published_at,coverage_status",
            "business_date DESC,product_id,warehouse_id", "source"),
    "simulated": ("lakehouse.simulated_analytics.mart_simulated_orders_daily", "business_date", None,
                  "data_origin='simulated'",
                  "business_date,completed_orders,simulated_units,simulated_merchandise_vnd,data_as_of,published_at",
                  "business_date DESC", "simulated"),
}
SUMMARY = {
    "finance": f"sum(direct_net_customer_amount),sum(partner_reported_net),sum(eligible_orders),{COVERAGE}",
    "settlement": f"sum(partner_reported_net),count(partner_reported_net),{COVERAGE}",
    "discounts": "sum(header_discount_amount),sum(eligible_orders)",
    "logistics": "sum(orders),sum(delivered),sum(terminal),sum(late_n),sum(eta_n),sum(redelivery_n),sum(attempt_n),sum(duration_seconds),sum(duration_n),sum(returned)",
    "inventory": "sum(stock_qty),count(days_of_stock),count(sell_through)",
    "simulated": "sum(completed_orders),sum(simulated_units),sum(simulated_merchandise_vnd)",
}
LABELS = {
    "finance": ("FIN02 Direct", "FIN05 Marketplace", "Đơn đủ điều kiện", "Độ phủ"),
    "settlement": ("Net dự kiến", "Số phạm vi có dữ liệu", "Độ phủ"),
    "discounts": ("Giảm giá trên đơn · VND", "Đơn đủ điều kiện"),
    "logistics": ("Đơn trong phạm vi", "Giao thành công", "Shipment đã kết thúc", "Trễ ETA", "Có ETA hợp lệ",
                  "Phải giao lại", "Có số lần giao", "Tổng thời gian giao (giây)", "Có thời gian hợp lệ", "Shipment hoàn về"),
    "inventory": ("Tồn tại lần quan sát", "Sản phẩm có days-of-stock", "Sản phẩm có sell-through"),
    "simulated": ("Đơn mô phỏng hoàn tất", "Sản lượng mô phỏng", "Tiền hàng mô phỏng"),
}
GATE = BoundedSemaphore(4)
ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")


def query(sql):
    return trino_query(sql, user="superset_reader")


def one(params, key, default=None):
    values = params.get(key, [])
    if len(values) > 1:
        raise ValueError("Mỗi bộ lọc chỉ nhận một giá trị.")
    return values[0] if values else default


def day(value):
    if not isinstance(value, str) or not ISO_DATE.fullmatch(value):
        raise ValueError("Ngày phải có định dạng YYYY-MM-DD.")
    return date.fromisoformat(value)


def dataset(name, params, execute=query):
    if name not in VIEWS:
        raise ValueError("Trang dữ liệu không hợp lệ.")
    if set(params) - {"start", "end", "channel", "carrier", "page"}:
        raise ValueError("Bộ lọc không được hỗ trợ.")
    table, clock, group, guard, columns, order, origin = VIEWS[name]
    table = table if table.startswith("lakehouse.") else AN + table
    channel = one(params, "channel", "all")
    if channel not in ("all", *CHANNELS):
        raise ValueError("Kênh bán không hợp lệ.")
    if group is None and channel != "all":
        raise ValueError("Trang này không hỗ trợ lọc kênh.")
    carrier = one(params, "carrier", "all")
    if carrier not in ("all", *CARRIERS) or (name != "logistics" and carrier != "all"):
        raise ValueError("Đơn vị vận chuyển không hợp lệ cho báo cáo này.")
    page = int(one(params, "page", "1"))
    if not 1 <= page <= 2000:
        raise ValueError("Trang ngoài giới hạn.")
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
        raise ValueError("Khoảng thời gian phải hợp lệ và không vượt 367 ngày.")
    if name == "inventory" and start != end:
        raise ValueError("Tồn hiện tại chỉ xem một ngày quan sát, không cộng qua ngày.")
    where = f"{guard} AND {clock} BETWEEN DATE '{start}' AND DATE '{end}'"
    if channel != "all":
        value = channel.removeprefix("direct_") if name in {"logistics", "campaigns", "quality", "ratings", "discounts"} else channel
        where += f" AND {group}='{value}'"
    if carrier != "all":
        where += f" AND carrier='{carrier}'"
    group_by = {"cohorts": "GROUP BY business_date",
                "spend-daily": "GROUP BY business_date",
                "spend-monthly": "GROUP BY business_date",
                "loyalty": "GROUP BY business_date,loyalty_tier,customer_dimension_match_basis"}.get(name, "")
    heading = {
        "cohorts": "business_date,customers,repeat_denominator,repeat_count,inactive_denominator,inactive_count,observed_through,data_as_of,published_at",
        "loyalty": "business_date,loyalty_tier,customer_dimension_match_basis,customers,eligible_orders,avg_spend_proxy,data_as_of,published_at",
        "spend-daily": "business_date,customers,eligible_orders,avg_spend_proxy,data_as_of,published_at",
        "spend-monthly": "business_date,customers,eligible_orders,avg_spend_proxy,data_as_of,published_at",
    }.get(name, columns)
    rows = execute(f"SELECT {columns} FROM {table} WHERE {where} {group_by} ORDER BY {order} OFFSET {(page-1)*25} LIMIT 26")
    values = execute(f"SELECT {SUMMARY[name]} FROM {table} WHERE {where}")[0] if name in SUMMARY else []
    chart = []
    if name == "finance":
        # Compare merchandise only. Direct net and marketplace net are different measures.
        chart = execute(f"SELECT channel,sum(comparable_merchandise),count(comparable_merchandise),count(*) FROM {table} WHERE {where} GROUP BY channel ORDER BY channel")
    return dict(view=name, origin=origin, start=str(start), end=str(end), channel=channel, carrier=carrier,
                channel_filter=group is not None, page=page, columns=heading.split(","), rows=rows[:25],
                has_next=len(rows) > 25, summary=list(zip(LABELS.get(name, ()), values, strict=True)), chart=chart)


def operations_status():
    base = os.getenv("SHOPVN_MONITOR_URL", "http://127.0.0.1:19108")
    with urlopen(base + "/api/status", timeout=4) as response:
        raw = json.load(response)
    services = raw.get("services", {})
    now = datetime.now(timezone.utc)
    heartbeat = raw.get("last_poll")
    stale = not heartbeat or (now - datetime.fromisoformat(heartbeat)).total_seconds() > 60
    fields = {
        "latest_run": ("dag_run_id", "status", "business_date", "finished_at", "amount_delta", "source_max_date"),
        "logistics": ("dag_run_id", "status", "start_date", "end_date", "requested", "found", "not_found", "transport_failed", "finished_at"),
        "marketplace": ("dag_run_id", "status", "start_date", "end_date", "expected_files", "verified_files", "missing_files", "rejected_files", "finished_at"),
        "inventory": ("dag_run_id", "status", "business_date", "finished_at", "eod_eligible"),
    }
    runs = {name: {k: raw[name].get(k) for k in keys} for name, keys in fields.items() if raw.get(name)}
    return {"stale": bool(stale), "last_poll": heartbeat, "services": services, "runs": runs,
            "alerts": raw.get("open_alerts", []), "last_eod": raw.get("last_eod_business_date"),
            "sla": raw.get("sla", {})}


class Handler(BaseHTTPRequestHandler):
    def deliver(self, status, payload, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy", "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
        self.end_headers()
        try:
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass  # The browser can cancel when switching analytical views.

    def json(self, status, value):
        self.deliver(status, json.dumps(value, ensure_ascii=False).encode(), "application/json; charset=utf-8")

    def do_GET(self):
        if self.headers.get("Host", "").split(":")[0] not in ("127.0.0.1", "localhost"):
            return self.json(403, {"error": "Ứng dụng chỉ phục vụ máy local."})
        if len(self.path) > 1000:
            return self.json(414, {"error": "URL vượt giới hạn."})
        url = urlsplit(self.path)
        resources = {"/": ("index.html", "text/html"), "/app.css": ("app.css", "text/css"),
                     "/app.js": ("app.js", "text/javascript")}
        if url.path in resources:
            filename, mime = resources[url.path]
            return self.deliver(200, (ASSETS / filename).read_bytes(), mime + "; charset=utf-8")
        if url.path == "/health":
            return self.json(200, {"status": "up", "scope": "http_process_only"})
        if url.path != "/api/ops" and not url.path.startswith("/api/view/"):
            return self.json(404, {"error": "Không tìm thấy chức năng."})
        if not GATE.acquire(blocking=False):
            return self.json(503, {"error": "Hệ thống đang bận. Vui lòng thử lại."})
        try:
            result = operations_status() if url.path == "/api/ops" else dataset(
                url.path.rsplit("/", 1)[1], parse_qs(url.query, keep_blank_values=True, max_num_fields=8))
            return self.json(200, result)
        except ValueError as exc:
            return self.json(400, {"error": str(exc)})
        except (OSError, RuntimeError, KeyError):
            return self.json(503, {"error": "Không đọc được dữ liệu đã công bố. Kiểm tra Trino hoặc bộ giám sát rồi thử lại."})
        finally:
            GATE.release()

    def do_POST(self):
        return self.json(405, {"error": "Giao diện phân tích chỉ đọc."})

    def log_message(self, format, *args):
        return


def main():
    port = int(os.getenv("SHOPVN_PORTAL_PORT", "18110"))
    print(f"ShopVN portal: http://127.0.0.1:{port}", flush=True)
    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
