"""Read-only verification of actual S3/S4 published slices via the same Trino engine BI uses."""

import json
from collections import Counter
from decimal import Decimal
from pathlib import Path

from shopvn.clients.trino import trino_query as query

AN = "lakehouse.analytics"


def verify_s3(folder):
    capture = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    state = json.loads((folder / "publication.json").read_text(encoding="utf-8"))
    digest = state["capture_sha256"]
    by_state = query(f"SELECT fetch_status,sum(orders) FROM {AN}.mart_operations_daily WHERE capture_sha256='{digest}' GROUP BY 1")
    assert Counter(dict(by_state)) == Counter(capture["counts"])
    assert query(f"SELECT sum(failed) FROM {AN}.mart_operations_daily WHERE capture_sha256='{digest}' AND fetch_status<>'success'") == [[0]]
    assert sum(n for _, n in by_state) == capture["requested"]
    attempts = dict(Counter(str(code) for b in capture["batches"] for code in b["attempts"]))
    return {"scope": [capture["start"], capture["end"]], "capture_sha256": digest, "requested": capture["requested"],
            "fetch_counts": dict(by_state), "request_attempt_codes": attempts, "mart_totals": state["totals"]}


def verify_s4(folder):
    state = json.loads((folder / "result.json").read_text(encoding="utf-8"))
    for table, count in state["rows"].items():
        assert query(f"SELECT count(*) FROM {AN}.{table}")[0][0] == count, table
    expected = query(f"SELECT sum(net_customer_amount),sum(eligible_order_count),sum(merchandise_less_order_refund_proxy) FROM {AN}.mart_fin02_daily")
    for table in ("mart_customer_spend_daily", "mart_customer_spend_monthly"):
        assert query(f"SELECT sum(net_customer_amount),sum(eligible_orders),sum(spend_proxy) FROM {AN}.{table}") == expected
    assert query(f"SELECT count(repeat_within_30_days),count(inactive_90_days) FROM {AN}.mart_customer_cohort") == [[0, 0]]
    assert query(f"SELECT count(days_of_stock),count(sell_through),sum(stock_qty) FROM {AN}.mart_inventory_availability") == [[0, 0, 5053681]]
    assert query(f"SELECT sum(review_count),sum(rating_sum) FROM {AN}.mart_product_rating_daily") == query(
        "SELECT count(*),sum(rating) FROM lakehouse.silver.direct_product_reviews WHERE rating BETWEEN 1 AND 5"
    )
    money = query(f"SELECT sum(merchandise_amount) FROM {AN}.mart_product_sales_daily")
    reference = query(f"SELECT sum(comparable_merchandise) FROM {AN}.mart_commerce_finance_daily WHERE report_type='sales'")
    assert Decimal(money[0][0]) == Decimal(reference[0][0])
    if "mart_product_rank_monthly" in state["rows"]:
        assert query(f"SELECT count(*) FROM {AN}.mart_product_rank_monthly WHERE coverage_status='partial_month_no_rank' AND best_sales_rank IS NOT NULL") == [[0]]
        assert query(f"SELECT count(*) FROM {AN}.mart_product_rank_monthly WHERE channel='direct_app' AND best_sales_rank=1")[0][0] > 0
    return {"rows": state["rows"], "input_snapshots": state["input_snapshots"], "fin02_vnd": expected[0][0],
            "verified_stock": 5053681, "unsupported_kpis_are_null": True}


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logistics", type=Path)
    parser.add_argument("subject", type=Path)
    args = parser.parse_args()
    print(json.dumps({"S3": verify_s3(args.logistics), "S4": verify_s4(args.subject)}, indent=2))
