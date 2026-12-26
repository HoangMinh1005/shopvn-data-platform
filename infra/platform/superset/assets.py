"""Versioned chart definitions. No credentials, raw data, or materialized demo numbers.

kind: "line" or "bar" draws a time series by business date; "table" keeps a detail table.
group: optional dimension used as the series split (for example channel).
"""

META = ("business_date", "data_origin", "coverage_status", "data_as_of", "published_at")
OPS = "mart_operations_daily"
COMMERCE = "mart_commerce_finance_daily"


def spec(title, table, dims, metrics=(), *, where=None, schema="analytics", kind=None, group=None):
    return dict(title=title, table=table, dims=list(dims), metrics=list(metrics), where=where,
                schema=schema, kind=kind, group=group)


DASHBOARDS = {
    "shopvn-finance": ("ShopVN Finance", [
        spec("Direct FIN02 sau hoàn tiền", "mart_fin02_daily", ("order_date", "channel", "data_as_of", "published_at", "data_origin", "coverage_status"),
             (("FIN02 VND", "SUM(net_customer_amount)"), ("Đơn hợp lệ", "SUM(eligible_order_count)")), kind="line", group="channel"),
        spec("Marketplace net và độ phủ", COMMERCE, (*META, "channel"),
             (("Net đối tác báo cáo VND", "SUM(partner_reported_net)"),), where="report_type='sales' AND channel NOT LIKE 'direct_%'",
             kind="area", group="channel"),
        spec("Giá trị hàng so sánh theo kênh", COMMERCE, (*META, "channel"),
             (("Merchandise VND", "SUM(comparable_merchandise)"),
              ("Giá trị đơn VND", "SUM(comparable_merchandise)/NULLIF(SUM(eligible_orders),0)")), where="report_type='sales'",
             kind="bar", group="channel"),
        spec("Lịch dự kiến T cộng 15 không phải tiền đã nhận", COMMERCE,
             ("report_date", "channel", "coverage_status", "data_origin", "data_as_of", "published_at"),
             (("Net dự kiến VND", "SUM(partner_reported_net)"),), where="report_type='scheduled_settlement'",
             kind="pie", group="channel"),
    ]),
    "shopvn-operations": ("ShopVN Operations", [
        spec("Độ phủ API theo ngày và kết quả lấy", OPS, (*META, "fetch_status"), (("Số đơn", "SUM(orders)"),),
             kind="bar", group="fetch_status"),
        spec("Tỷ lệ giao hàng và mẫu số theo đơn vị vận chuyển", OPS, (*META, "carrier"),
             (("Đơn terminal", "SUM(terminal)"), ("Tỷ lệ giao được", "SUM(delivered)*1.0/NULLIF(SUM(terminal),0)"),
              ("Tỷ lệ thất bại hoặc hoàn về", "(SUM(failed)+SUM(returned))*1.0/NULLIF(SUM(terminal),0)"),
              ("Trễ ETA", "SUM(late_n)*1.0/NULLIF(SUM(eta_n),0)"),
              ("Giao lại", "SUM(redelivery_n)*1.0/NULLIF(SUM(attempt_n),0)"),
              ("Giờ giao trung bình", "SUM(duration_seconds)/3600.0/NULLIF(SUM(duration_n),0)")), where="fetch_status='success'",
             kind="line", group="carrier"),
        spec("Nguyên nhân giao thất bại theo khu vực", OPS, (*META, "carrier", "province", "failure_reason"),
             (("Đơn thất bại", "SUM(failed)"),), where="shipment_status='failed'", kind="pie", group="failure_reason"),
    ]),
    "shopvn-customer": ("ShopVN Customer và Marketing", [
        spec("Chi tiêu direct proxy theo ngày và hạng quan sát", "mart_customer_spend_daily", (*META, "loyalty_tier", "customer_dimension_match_basis"),
             (("Chi tiêu bình quân proxy VND", "SUM(spend_proxy)/NULLIF(COUNT(DISTINCT customer_ref),0)"),),
             kind="smooth", group="loyalty_tier"),
        spec("Top khách direct theo tháng proxy", "mart_customer_spend_monthly", (*META, "spend_rank", "customer_ref", "spend_proxy"), where="spend_rank<=20",
             kind="table"),
        spec("Mua lại 30 ngày và inactivity 90 ngày", "mart_customer_cohort", META,
             (("Cohort đủ 30 ngày", "COUNT(repeat_within_30_days)"), ("Cohort đủ 90 ngày", "COUNT(inactive_90_days)"),
              ("Tỷ lệ mua lại", "COUNT_IF(repeat_within_30_days)*1.0/NULLIF(COUNT(repeat_within_30_days),0)"),
              ("Tỷ lệ inactive", "COUNT_IF(inactive_90_days)*1.0/NULLIF(COUNT(inactive_90_days),0)")),
             kind="bar"),
        spec("Đơn dùng voucher theo chiến dịch không phải ROI", "mart_campaign_daily", (*META, "campaign_id", "channel"),
             (("Đơn hợp lệ", "SUM(eligible_orders)"), ("Giảm giá cấp đơn VND", "SUM(header_discount_amount)")),
             kind="area", group="channel"),
    ]),
    "shopvn-product": ("ShopVN Product và Inventory", [
        spec("Sản lượng và giá trị hàng theo sản phẩm", "mart_product_sales_daily", (*META, "channel", "category", "product_name"),
             (("Sản lượng", "SUM(units_sold)"), ("Tiền hàng VND", "SUM(merchandise_amount)"),
              ("Biên ước tính không phải lợi nhuận ròng", "SUM(margin_proxy)")),
             kind="bar", group="channel"),
        spec("Đánh giá sản phẩm chỉ kênh direct", "mart_product_rating_daily", (*META, "product_id"),
             (("Số đánh giá", "SUM(review_count)"), ("Điểm bình quân", "SUM(rating_sum)*1.0/NULLIF(SUM(review_count),0)")),
             kind="bar"),
        spec("Tồn hiện tại và chỉ số khả dụng", "mart_inventory_availability",
             (*META, "product_id", "stock_qty", "coverage_days", "days_of_stock", "days_of_stock_status", "sell_through_status"),
             kind="table"),
        spec("Mặt hàng bán nhanh hoặc chậm chỉ xếp hạng tháng đủ dữ liệu", "mart_product_rank_monthly",
             (*META, "channel", "category", "product_name", "units_sold", "best_sales_rank", "slow_sales_rank"),
             where="best_sales_rank<=3 OR slow_sales_rank<=3", kind="table"),
    ]),
    # Simulated data is shown only in the Portal (Mô phỏng). Superset does not duplicate it.
}
