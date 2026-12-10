"""Timed local acceptance against real source containers; does not alter their data."""

import argparse
import json
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from verify_airflow import Airflow, certified_snapshot

from shopvn.clients.trino import trino_query

ROOT = Path(__file__).resolve().parents[2]
VERIFY = ROOT / "runtime/s7"


def execute(api, dag, conf, *, expected="success", timeout=1800):
    name = "manual__s7_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
    start = time.monotonic()
    api.call(f"dags/{dag}/dagRuns", {"dag_run_id": name, "logical_date": None, "conf": conf})
    path = f"dags/{dag}/dagRuns/{name}"
    while time.monotonic() - start < timeout:
        run = api.call(path)
        if run["state"] in ("success", "failed"):
            tasks = api.call(path + "/taskInstances")["task_instances"]
            result = dict(dag=dag, run_id=name, state=run["state"], seconds=round(time.monotonic() - start, 2),
                          scope={k: v for k, v in conf.items() if "date" in k},
                          tasks=[{k: t[k] for k in ("task_id", "state", "try_number")} for t in tasks])
            print(json.dumps(result), flush=True)
            if run["state"] != expected:
                raise RuntimeError(f"Unexpected Airflow state for {dag}/{name}: {run['state']}")
            return result
        time.sleep(3)
    raise TimeoutError(f"Timed out waiting for {dag}/{name}; inspect Airflow before retrying")


def write_report(result, name):
    VERIFY.mkdir(parents=True, exist_ok=True)
    target = VERIFY / (name + ".json")
    temp = target.with_suffix(".partial")
    temp.write_text(json.dumps(result, indent=2), encoding="utf-8")
    temp.replace(target)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logistics-from", default="2026-06-07", type=date.fromisoformat)
    parser.add_argument("--logistics-to", default="2026-06-07", type=date.fromisoformat)
    parser.add_argument("--logistics-only", action="store_true")
    args = parser.parse_args()
    if not 0 <= (args.logistics_to - args.logistics_from).days <= 30:
        parser.error("Expected ordered Logistics range of at most 31 days")
    api = Airflow(json.loads((ROOT / "runtime/airflow/local-access.json").read_text()))
    result = {"status": "running", "clock": "wall time from trigger to terminal state", "runs": []}
    report_name = f"logistics-{args.logistics_from}-{args.logistics_to}" if args.logistics_only else "actual-e2e"
    try:
        if not args.logistics_only:
            before = certified_snapshot()
            result["runs"].append(execute(api, "shopvn_direct_finance",
                                          {"business_date": "2026-06-07", "force_validation_failure": True}, expected="failed"))
            assert before == certified_snapshot(), "Failed gate changed certified table"
            result["blocked_certified_snapshot"] = before
            assert any(t["task_id"] == "validate_candidate" and t["state"] == "failed"
                       for t in result["runs"][-1]["tasks"])
            start = time.monotonic()
            result["runs"].append(execute(api, "shopvn_direct_finance", {"business_date": "2026-06-07"}))
            result["recovery_seconds_from_detected_failure"] = round(time.monotonic() - start, 2)
            result["recovery_under_2h_in_this_trial"] = time.monotonic() - start < 7200
            write_report(result, report_name)
            result["runs"].append(execute(api, "shopvn_marketplace_finance",
                                          {"start_date": "2026-06-01", "end_date": "2026-06-30"}))
            result["runs"].append(execute(api, "shopvn_inventory_observation", {"mode": "current"}))
        day = args.logistics_from
        while day <= args.logistics_to:
            result["runs"].append(execute(api, "shopvn_logistics_operations",
                                          {"start_date": str(day), "end_date": str(day), "max_orders": 25000}))
            write_report(result, report_name)
            day += timedelta(days=1)
        actual = trino_query(f"""SELECT count(DISTINCT order_date),sum(orders),sum(CASE WHEN fetch_status='success'
           THEN orders ELSE 0 END),sum(CASE WHEN fetch_status='transport_failed' THEN orders ELSE 0 END)
           FROM lakehouse.analytics.mart_operations_daily WHERE order_date BETWEEN DATE '{args.logistics_from}' AND DATE '{args.logistics_to}'""")
        expected = trino_query(f"""SELECT count(*) FROM lakehouse.gold.fact_order WHERE data_origin='source'
           AND order_date BETWEEN DATE '{args.logistics_from}' AND DATE '{args.logistics_to}'""")
        assert actual[0][1] == expected[0][0] and actual[0][3] == 0
        result["logistics_days_orders_found_failed"] = actual[0]
        if not args.logistics_only:
            result["fin02_vnd"] = trino_query("SELECT sum(net_customer_amount) FROM lakehouse.analytics.mart_fin02_daily")[0][0]
            result["marketplace_fin05_vnd"] = trino_query("SELECT sum(partner_reported_net) FROM lakehouse.analytics.mart_commerce_finance_daily WHERE report_type='sales'")[0][0]
            result["current_stock"] = trino_query("SELECT count(*),sum(stock_qty) FROM lakehouse.analytics.current_stock")[0]
        result["status"] = "passed"
    except Exception:
        result["status"] = "failed"
        raise
    finally:
        write_report(result, report_name)


if __name__ == "__main__":
    main()
