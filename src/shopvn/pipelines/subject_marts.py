"""S4 subject marts: source-bounded KPI numerators, denominators and explicit exceptions."""

import json
from datetime import datetime, timezone

from shopvn.common.iceberg import replace_table
from shopvn.common.spark_runtime import acquire_writer_lock
from shopvn.pipelines.marketplace import snapshot

INPUTS = {
    "orders_input": "gold.fact_order", "sales_input": "gold.fact_sales_line",
    "products_input": "gold.dim_product", "customers_input": "gold.dim_customer",
    "channels_input": "gold.dim_channel", "direct_release": "analytics.mart_fin02_daily",
    "sales_release": "analytics.mart_commerce_finance_daily", "stock_input": "analytics.current_stock",
    "vouchers_input": "silver.direct_vouchers", "reviews_input": "silver.direct_product_reviews",
    "movements_input": "silver.direct_inventory_transactions",
}

MARTS = {
    "mart_customer_spend_daily": """SELECT order_date business_date, customer_ref, loyalty_tier,
         customer_dimension_match_basis, count(*) eligible_orders, sum(net_customer_amount) net_customer_amount,
         sum(merchandise_less_order_refund_proxy) spend_proxy FROM eligible_orders
         GROUP BY order_date, customer_ref, loyalty_tier, customer_dimension_match_basis""",
    "mart_customer_spend_monthly": """WITH monthly AS (
         SELECT trunc(order_date,'MONTH') business_date, customer_ref, count(*) eligible_orders,
         sum(net_customer_amount) net_customer_amount, sum(merchandise_less_order_refund_proxy) spend_proxy
         FROM eligible_orders GROUP BY trunc(order_date,'MONTH'), customer_ref)
         SELECT *, dense_rank() OVER (PARTITION BY business_date ORDER BY spend_proxy DESC) spend_rank
         FROM monthly""",
    "mart_customer_cohort": """WITH ordered AS (
          SELECT customer_ref, order_date, row_number() OVER (PARTITION BY customer_ref ORDER BY order_date, source_order_id) rn
          FROM eligible_orders), first_two AS (
          SELECT customer_ref, min(order_date) business_date,
          max(CASE WHEN rn=2 THEN order_date END) second_day, max(order_date) last_order_date
          FROM ordered GROUP BY customer_ref), dates AS (
          SELECT max(order_date) observed_through, count(DISTINCT order_date) days_observed,
            datediff(max(order_date),min(order_date))+1 span_days FROM orders_input WHERE data_origin='source')
          SELECT f.*, d.observed_through,
          CASE WHEN d.days_observed=d.span_days AND date_add(business_date,30)<=observed_through
               THEN coalesce(second_day<=date_add(business_date,30),false) END repeat_within_30_days,
          CASE WHEN d.days_observed=d.span_days AND d.days_observed>=90
               THEN datediff(observed_through,last_order_date)>=90 END inactive_90_days,
          'first_observed_order_not_lifetime_first' cohort_basis
          FROM first_two f CROSS JOIN dates d""",
    "mart_campaign_daily": """SELECT o.order_date business_date, o.channel,
          coalesce(v.campaign_id,'unknown') campaign_id, o.voucher_code,
          count(*) eligible_orders, count(DISTINCT o.customer_ref) eligible_customers,
          sum(o.merchandise_amount) merchandise_amount, sum(o.header_discount_amount) header_discount_amount,
          sum(o.merchandise_less_order_refund_proxy) spend_proxy
          FROM eligible_orders o LEFT JOIN vouchers_input v ON o.voucher_code=v.voucher_code
          WHERE o.voucher_code IS NOT NULL AND o.voucher_code<>''
          GROUP BY o.order_date,o.channel,coalesce(v.campaign_id,'unknown'),o.voucher_code""",
    "mart_direct_discount_daily": """SELECT order_date business_date, channel, count(*) eligible_orders,
          sum(header_discount_amount) header_discount_amount FROM eligible_orders GROUP BY order_date,channel""",
    "mart_product_sales_daily": """WITH by_product AS (
          SELECT f.business_date, f.channel, p.product_id,
          sum(f.quantity) units_sold, sum(f.net_merchandise_before_refund) merchandise_amount,
          sum(CASE WHEN f.source_system='postgres/shopvn' THEN f.item_discount_amount END) item_discount_amount,
          sum(CASE WHEN p.cost_price IS NOT NULL THEN
              CASE WHEN f.source_system='postgres/shopvn' THEN f.net_merchandise_before_refund
                   ELSE f.partner_reported_net_amount END - f.quantity*p.cost_price END) margin_proxy,
          count(*) eligible_lines,count(p.cost_price) cost_observed_lines,
          sum(CASE WHEN f.product_dimension_match_basis='initial_snapshot_fallback' THEN 1 ELSE 0 END) fallback_lines
          FROM eligible_lines f JOIN products_input p ON p.product_key=f.product_key
          GROUP BY f.business_date,f.channel,p.product_id)
          SELECT r.business_date,r.channel,p.product_id,p.category,p.product_name,r.coverage_status,
          CASE WHEN r.units_sold IS NOT NULL THEN coalesce(b.units_sold,0) END units_sold,
          CASE WHEN r.units_sold IS NOT NULL THEN coalesce(b.merchandise_amount,0) END merchandise_amount,
          b.item_discount_amount,b.margin_proxy,b.eligible_lines,b.cost_observed_lines,b.fallback_lines,
          'cost_as_observed_before_refund_not_net_profit' margin_basis
          FROM sales_release r CROSS JOIN products_input p
          LEFT JOIN by_product b ON b.business_date=r.business_date AND b.channel=r.channel AND b.product_id=p.product_id
          WHERE r.report_type='sales' AND p.is_current AND (p.is_active OR b.product_id IS NOT NULL)""",
    "mart_product_rating_daily": """SELECT cast(created_at as date) business_date, product_id,
          count(*) review_count, sum(rating) rating_sum, sum(rating)/count(*) avg_rating,
          'direct_only_source_date' rating_basis
          FROM reviews_input WHERE rating BETWEEN 1 AND 5 GROUP BY cast(created_at as date),product_id""",
    "mart_inventory_availability": """WITH observations AS (
          SELECT to_date(from_utc_timestamp(observed_at,'Asia/Ho_Chi_Minh')) business_date, product_id,
                 sum(stock_qty) stock_qty,max(observed_at) stock_observed_at
          FROM stock_input WHERE data_origin='source'
          GROUP BY to_date(from_utc_timestamp(observed_at,'Asia/Ho_Chi_Minh')),product_id),
          covered_days AS (
          SELECT business_date FROM sales_release WHERE report_type='sales'
          GROUP BY business_date HAVING count(*)=5 AND count(units_sold)=5 AND min(CASE
          WHEN coverage_status IN ('verified','verified_snapshot') THEN 1 ELSE 0 END)=1),
          sold AS (SELECT l.business_date,p.product_id,sum(l.quantity) units
          FROM eligible_lines l JOIN products_input p USING(product_key) GROUP BY 1,2),
          velocity AS (
          SELECT o.business_date,o.product_id,count(DISTINCT d.business_date) coverage_days,
              coalesce(sum(l.units),0) trailing_units
          FROM observations o LEFT JOIN covered_days d ON d.business_date BETWEEN date_sub(o.business_date,7) AND date_sub(o.business_date,1)
          LEFT JOIN sold l ON l.business_date=d.business_date AND l.product_id=o.product_id
          GROUP BY o.business_date,o.product_id)
          SELECT o.*,v.coverage_days,CASE WHEN v.coverage_days=7 THEN v.trailing_units END trailing_units,
          CASE WHEN v.coverage_days=7 AND v.trailing_units>0 THEN o.stock_qty*7.0/v.trailing_units END days_of_stock,
          CASE WHEN v.coverage_days<7 THEN 'sales_window_incomplete'
               WHEN v.trailing_units=0 THEN 'zero_sales_velocity' ELSE 'available' END days_of_stock_status,
          cast(null AS decimal(18,6)) sell_through,'missing_opening_stock_and_receipts' sell_through_status
          FROM observations o JOIN velocity v ON o.product_id=v.product_id AND o.business_date=v.business_date""",
    "mart_product_rank_monthly": """WITH coverage AS (
          SELECT trunc(business_date,'MONTH') business_date,channel,count(DISTINCT business_date) scoped_days,
                 sum(CASE WHEN coverage_status IN ('verified','verified_snapshot') AND units_sold IS NOT NULL THEN 1 ELSE 0 END) verified_days
          FROM sales_release WHERE report_type='sales' GROUP BY 1,2), monthly AS (
          SELECT trunc(business_date,'MONTH') business_date,channel,product_id,category,product_name,sum(units_sold) units_sold
          FROM product_sales_candidate GROUP BY 1,2,3,4,5), ranks AS (
          SELECT m.*, c.verified_days,c.scoped_days,
                 dense_rank() OVER (PARTITION BY m.business_date,m.channel,m.category ORDER BY m.units_sold DESC NULLS LAST) fastest,
                 dense_rank() OVER (PARTITION BY m.business_date,m.channel,m.category ORDER BY m.units_sold ASC NULLS LAST) slowest
          FROM monthly m JOIN coverage c USING(business_date,channel))
          SELECT business_date,channel,product_id,category,product_name,units_sold,verified_days,scoped_days,
          CASE WHEN verified_days=day(last_day(business_date)) THEN fastest END best_sales_rank,
          CASE WHEN verified_days=day(last_day(business_date)) THEN slowest END slow_sales_rank,
          CASE WHEN verified_days=day(last_day(business_date)) THEN 'verified_calendar_month' ELSE 'partial_month_no_rank' END coverage_status,
          'currently_active_or_observed_sales_not_historical_assortment' assortment_basis
          FROM ranks""",
}

KEYS = {
    "mart_customer_spend_daily": "business_date,customer_ref,loyalty_tier,customer_dimension_match_basis",
    "mart_customer_spend_monthly": "business_date,customer_ref", "mart_customer_cohort": "customer_ref",
    "mart_campaign_daily": "business_date,channel,campaign_id,voucher_code",
    "mart_direct_discount_daily": "business_date,channel",
    "mart_product_sales_daily": "business_date,channel,product_id",
    "mart_product_rating_daily": "business_date,product_id", "mart_inventory_availability": "business_date,product_id",
    "mart_product_rank_monthly": "business_date,channel,product_id",
}


def validate_inputs(spark):
    # Certified day/channel aggregates detect intermediate or stale fact writes.
    for statement in (
        """WITH a AS (SELECT order_date,channel,count(*) n,sum(net_customer_amount) amount
             FROM eligible_orders GROUP BY 1,2), b AS
             (SELECT order_date,channel,eligible_order_count n,net_customer_amount amount FROM direct_release)
             SELECT * FROM a FULL JOIN b USING(order_date,channel)
             WHERE NOT (a.n <=> b.n) OR NOT (a.amount <=> b.amount)""",
        """WITH a AS (SELECT business_date,channel,sum(quantity) n,sum(net_merchandise_before_refund) amount,
             sum(partner_reported_net_amount) net FROM eligible_lines GROUP BY 1,2), b AS (
             SELECT business_date,channel,units_sold n,comparable_merchandise amount,partner_reported_net net
             FROM sales_release WHERE report_type='sales' AND units_sold IS NOT NULL)
             SELECT * FROM a FULL JOIN b USING(business_date,channel)
             WHERE (a.n IS NOT NULL AND b.n IS NULL) OR coalesce(a.n,0)<>b.n
                OR coalesce(a.amount,0)<>b.amount OR NOT (coalesce(a.net,0) <=> coalesce(b.net,0))""",
        """SELECT product_key FROM eligible_lines WHERE product_key IS NULL OR
             product_key NOT IN (SELECT product_key FROM products_input)""",
        """SELECT voucher_code FROM vouchers_input GROUP BY voucher_code HAVING count(*)>1""",
    ):
        if spark.sql(statement).limit(1).count():
            raise ValueError("Subject marts input reconciliation failed")


def run(spark, target, *, publish=False, force_failure=False):
    from pyspark.sql import functions as f

    lock = acquire_writer_lock(spark)
    try:
        refs = {name: snapshot(spark, f"shopvn.{table}") for name, table in INPUTS.items()}
        for name, table in INPUTS.items():
            spark.read.option("snapshot-id", str(refs[name])).table(f"shopvn.{table}").createOrReplaceTempView(name)
        spark.sql("""SELECT o.*,c.customer_ref,c.loyalty_tier FROM orders_input o
                   JOIN customers_input c USING(customer_key)
                   WHERE o.data_origin='source' AND o.source_system='postgres/shopvn' AND o.is_revenue_eligible""").createOrReplaceTempView("eligible_orders")
        spark.sql("""SELECT s.*,to_date(cast(s.order_date_key AS string),'yyyyMMdd') business_date,c.channel_code channel
                   FROM sales_input s JOIN channels_input c USING(channel_key)
                   WHERE s.data_origin='source' AND s.is_sales_eligible""").createOrReplaceTempView("eligible_lines")
        validate_inputs(spark)
        frames, counts = {}, {}
        for name, sql in MARTS.items():
            # Materialize each candidate once so checks and eventual publication use the same rows.
            path = str(target / "candidate" / name)
            spark.sql(sql).write.mode("overwrite").parquet(path)
            frame = spark.read.parquet(path)
            if frame.groupBy(*KEYS[name].split(",")).count().filter("count>1").limit(1).count():
                raise ValueError(f"Duplicate subject mart grain: {name}")
            counts[name] = frame.count()
            frames[name] = frame
            if name == "mart_product_sales_daily":
                frame.createOrReplaceTempView("product_sales_candidate")
        if force_failure:
            raise ValueError("Forced subject-mart gate failure")
        source_as_of = {
            name: spark.sql(sql).first()[0] for name, sql in {
                "direct": "SELECT max(data_as_of) FROM direct_release",
                "marketplace": "SELECT max(data_as_of) FROM sales_release",
            }.items()
        }
        now = datetime.now(timezone.utc).isoformat()
        if publish:
            for name, frame in frames.items():
                as_of = (f.col("stock_observed_at") if name == "mart_inventory_availability" else
                         f.lit(source_as_of["marketplace"] if name in {"mart_product_sales_daily", "mart_product_rank_monthly"}
                               else source_as_of["direct"]))
                output = (frame.withColumn("data_origin", f.lit("source"))
                          .withColumn("data_as_of", as_of.cast("timestamp"))
                          .withColumn("published_at", f.to_timestamp(f.lit(now)))
                          .withColumn("input_snapshots", f.lit(json.dumps(refs, sort_keys=True))))
                if "coverage_status" not in frame.columns:
                    output = output.withColumn("coverage_status", f.lit("observed_source_scope"))
                replace_table(spark, output, f"shopvn.analytics.{name}", target / "publish")
            for name, sql in {
                "dim_voucher": "SELECT * FROM vouchers_input",
                "fact_product_review": "SELECT review_id,order_id,product_id,rating,created_at,snapshot_id FROM reviews_input WHERE rating BETWEEN 1 AND 5",
                "fact_inventory_transaction": "SELECT * FROM movements_input",
            }.items():
                replace_table(spark, spark.sql(sql).withColumn("data_origin", f.lit("source")),
                              f"shopvn.gold.{name}", target / "publish")
        return {"status": "published" if publish else "validated", "rows": counts, "input_snapshots": refs,
                "published_at": now if publish else None}
    finally:
        lock.close()
