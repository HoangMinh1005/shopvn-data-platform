"""Exercise Superset dashboard, dataset and chart APIs against the local certified publication."""

import http.cookiejar
import io
import json
import urllib.error
import urllib.request
from pathlib import Path
from zipfile import ZipFile

from shopvn.clients.trino import trino_query

URL = "http://127.0.0.1:18088"
SLUGS = ("shopvn-finance", "shopvn-operations", "shopvn-customer", "shopvn-product", "shopvn-simulated")


def verify():
    out = Path("runtime/superset")
    secrets = dict(line.split("=", 1) for line in (out / "credentials.env").read_text().splitlines())
    client = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
    headers = {"Content-Type": "application/json", "Referer": URL + "/"}

    def api(path, body=None, *, binary=False):
        request = urllib.request.Request(URL + path, data=None if body is None else json.dumps(body).encode(), headers=headers)
        try:
            with client.open(request, timeout=90) as response:
                return response.read() if binary else json.load(response)
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"{path} returned {exc.code}: {exc.read(600).decode(errors='replace')}") from None

    token = api("/api/v1/security/login", {"username": "admin", "password": secrets["SUPERSET_ADMIN_PASSWORD"],
                                          "provider": "db", "refresh": False})["access_token"]
    headers["Authorization"] = "Bearer " + token
    headers["X-CSRFToken"] = api("/api/v1/security/csrf_token/")["result"]
    dashboards, ids = {}, []
    direct_context = None
    for slug in SLUGS:
        board = api(f"/api/v1/dashboard/{slug}")["result"]
        ids.append(board["id"])
        charts = api(f"/api/v1/dashboard/{board['id']}/charts")["result"]
        assert charts, slug
        evidence = []
        for listed in charts:
            chart = api(f"/api/v1/chart/{listed['id']}")["result"]
            cx = json.loads(chart["query_context"])
            if chart["slice_name"].startswith("Direct FIN02"):
                direct_context = json.loads(chart["query_context"])
            cx["force"] = True
            try:
                result = api("/api/v1/chart/data", cx)["result"][0]
            except RuntimeError as exc:
                raise RuntimeError(f"Chart {chart['slice_name']}: {exc}") from exc
            if result.get("error") or result["rowcount"] <= 0:
                raise ValueError(f"Chart failed: {chart['slice_name']} {result.get('error')}")
            evidence.append({"chart_id": chart["id"], "name": chart["slice_name"], "rows_returned": result["rowcount"]})
        dashboards[slug] = evidence
    # Verify a concrete time selection via chart queries rather than assuming imported filters work.
    assert direct_context is not None
    cx = direct_context
    cx["queries"][0]["time_range"] = "2026-06-30 : 2026-07-01"
    filtered = api("/api/v1/chart/data", cx)["result"][0]
    assert filtered["rowcount"] == 2 and all(str(row["order_date"]).startswith("2026-06-30") or
                                            row["order_date"] == 1782777600000 for row in filtered["data"])
    official = trino_query("SELECT sum(net_customer_amount) FROM lakehouse.analytics.mart_fin02_daily", user="superset_reader")
    assert official == [["1648602104364.00"]]
    for forbidden in ("SELECT count(*) FROM lakehouse.gold.fact_order",
                      "DELETE FROM lakehouse.analytics.mart_fin02_daily WHERE false"):
        try:
            trino_query(forbidden, user="superset_reader")
        except RuntimeError as exc:
            assert "Access Denied" in str(exc), str(exc)
        else:
            raise AssertionError("Superset reader permission unexpectedly granted")
    archive = api("/api/v1/dashboard/export/?q=!(" + ",".join(map(str, ids)) + ")", binary=True)
    with ZipFile(io.BytesIO(archive)) as bundle:
        for name in bundle.namelist():
            payload = bundle.read(name)
            assert all(value.encode() not in payload for value in secrets.values()), "Secret in dashboard export"
    (out / "dashboard-export.zip").write_bytes(archive)
    status = {"status": "passed", "dashboards": dashboards, "time_filter_rows": filtered["rowcount"],
              "direct_fin02_vnd": official[0][0], "read_only_and_no_gold": True, "export_no_local_secrets": True}
    (out / "verification.json").write_text(json.dumps(status, ensure_ascii=False, indent=2), encoding="utf-8")
    print("Superset verified", len(dashboards), "dashboards and", sum(map(len, dashboards.values())), "charts")


if __name__ == "__main__":
    verify()
