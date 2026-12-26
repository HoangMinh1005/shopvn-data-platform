"""Idempotent local Superset metadata provisioning for versioned ShopVN dashboard assets."""

import json
import os
import subprocess
from pathlib import Path

from assets import DASHBOARDS
from superset import db
from superset.app import create_app

TIMESERIES = {"line": "echarts_timeseries_line", "bar": "echarts_timeseries_bar",
              "area": "echarts_area", "smooth": "echarts_timeseries_smooth"}


def create_assets(app):
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    adm = app.appbuilder.sm.find_user(username="admin")
    if not adm:
        adm = app.appbuilder.sm.add_user("admin", "ShopVN", "Local", "admin@example.invalid",
                                        app.appbuilder.sm.find_role("Admin"), os.environ["SUPERSET_ADMIN_PASSWORD"])
    if not adm:
        raise RuntimeError("Unable to provision local admin")
    database = db.session.query(Database).filter_by(database_name="ShopVN Certified Lakehouse").one_or_none()
    if database is None:
        database = Database(database_name="ShopVN Certified Lakehouse",
                            sqlalchemy_uri="trino://superset_reader@trino:8080/lakehouse/analytics")
        db.session.add(database)
        db.session.flush()
    database.allow_dml = False
    database.allow_ctas = False
    database.allow_cvas = False
    database.expose_in_sqllab = False
    for slug, (title, configs) in DASHBOARDS.items():
        board = db.session.query(Dashboard).filter_by(slug=slug).one_or_none()
        if board is None:
            board = Dashboard(slug=slug, dashboard_title=title, owners=[adm], published=True)
            db.session.add(board)
            db.session.flush()
        layout = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
                  "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]}}
        charts = []
        for idx, spec in enumerate(configs):
            name = f"{slug.replace('-', '_')}_{idx+1}"
            dataset = db.session.query(SqlaTable).filter_by(database_id=database.id, table_name=name).one_or_none()
            if dataset is None:
                dataset = SqlaTable(database=database, table_name=name, schema=spec["schema"], owners=[adm])
                db.session.add(dataset)
            dataset.sql = f"SELECT * FROM lakehouse.{spec['schema']}.{spec['table']}"
            if spec['table'] == 'mart_fin02_daily':
                dataset.sql = """SELECT d.*, 'source' AS data_origin, 'verified_snapshot_scope' AS coverage_status,
                                 h.published_at FROM lakehouse.analytics.mart_fin02_daily d CROSS JOIN
                                 (SELECT max(made_current_at) published_at FROM lakehouse.analytics."mart_fin02_daily$history") h"""
            elif spec['table'] == 'mart_operations_daily':
                dataset.sql = "SELECT *, order_date AS business_date FROM lakehouse.analytics.mart_operations_daily"
            if spec["where"]:
                dataset.sql += " WHERE " + spec["where"]
            db.session.flush()
            dataset.fetch_metadata()
            dataset.main_dttm_col = next((x for x in ("business_date", "order_date", "report_date") if x in spec["dims"]), None)
            metrics = [dict(expressionType="SQL", sqlExpression=sql, label=label, hasCustomLabel=True)
                       for label, sql in spec["metrics"]]
            kind = spec["kind"] or ("bar" if metrics and dataset.main_dttm_col else "table")
            dttm = dataset.main_dttm_col
            group_cols = [spec["group"]] if spec["group"] else []
            common = {"datasource": f"{dataset.id}__table", "adhoc_filters": [], "time_range": "No filter"}
            if kind in TIMESERIES and metrics and dttm:
                viz = TIMESERIES[kind]
                args = {**common, "viz_type": viz, "x_axis": dttm, "granularity_sqla": dttm, "time_grain_sqla": "P1D",
                        "metrics": metrics, "groupby": group_cols, "row_limit": 500, "order_desc": True,
                        "x_axis_sort_asc": True, "show_legend": True, "rich_tooltip": True, "orientation": "vertical",
                        "stack": False, "show_value": False, "zoomable": False, "markerEnabled": False,
                        "color_scheme": "supersetColors"}
                columns = [{"timeGrain": "P1D", "columnType": "BASE_AXIS", "sqlExpression": dttm, "label": dttm,
                            "expressionType": "SQL"}, *group_cols]
                query = {"columns": columns, "metrics": metrics, "filters": [], "row_limit": 500,
                         "granularity": dttm, "time_range": "No filter", "is_timeseries": True}
            elif kind == "pie" and metrics and group_cols:
                viz = "pie"
                args = {**common, "viz_type": viz, "metric": metrics[0], "metrics": metrics[:1], "groupby": group_cols,
                        "row_limit": 20, "sort_by_metric": True, "donut": True, "show_labels": True,
                        "label_type": "key_percent", "number_format": "SMART_NUMBER", "color_scheme": "supersetColors"}
                query = {"columns": group_cols, "metrics": metrics[:1], "filters": [], "row_limit": 20,
                         "time_range": "No filter", "orderby": [[metrics[0], False]]}
            else:
                viz = "table"
                args = {"datasource": f"{dataset.id}__table", "viz_type": "table", "query_mode": "aggregate" if metrics else "raw",
                        "groupby": spec["dims"] if metrics else [], "all_columns": [] if metrics else spec["dims"],
                        "metrics": metrics, "adhoc_filters": [], "row_limit": 200, "time_range": "No filter",
                        "server_page_length": 15, "allow_render_html": False}
                query = {"time_range": "No filter", "granularity": dttm, "columns": spec["dims"],
                         "metrics": metrics, "filters": [], "row_limit": 200,
                         "orderby": [[spec["dims"][0], True]] if spec["dims"] else []}
            query_context = {"datasource": {"id": dataset.id, "type": "table"}, "force": False,
                             "queries": [query], "result_format": "json", "result_type": "full"}
            chart = db.session.query(Slice).filter_by(slice_name=spec["title"], datasource_id=dataset.id).one_or_none()
            if chart is None:
                chart = Slice(slice_name=spec["title"], datasource_id=dataset.id, datasource_type="table", owners=[adm])
                db.session.add(chart)
            chart.viz_type = viz
            chart.params = json.dumps(args, ensure_ascii=False)
            chart.query_context = json.dumps(query_context, ensure_ascii=False)
            db.session.flush()
            charts.append(chart)
            row_id, chart_id = f"ROW-{idx}", f"CHART-{chart.id}"
            layout["GRID_ID"]["children"].append(row_id)
            layout[row_id] = {"id": row_id, "type": "ROW", "children": [chart_id], "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            layout[chart_id] = {"id": chart_id, "type": "CHART", "children": [], "parents": ["ROOT_ID", "GRID_ID", row_id],
                                "meta": {"chartId": chart.id, "sliceName": chart.slice_name, "width": 12, "height": 48}}
        board.slices = charts
        board.position_json = json.dumps(layout, ensure_ascii=False)
        board.json_metadata = json.dumps({"filter_scopes": {}, "refresh_frequency": 0, "native_filter_configuration": [
            {"id": "NATIVE_FILTER-business-period", "name": "Khoảng ngày nghiệp vụ", "filterType": "filter_time",
             "type": "NATIVE_FILTER", "targets": [{}], "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
             "defaultDataMask": {"extraFormData": {}, "filterState": {}}, "cascadeParentIds": [],
             "controlValues": {"enableEmptyFilter": False}, "description": "Lọc theo ngày của từng bộ dữ liệu; settlement dùng ngày dự kiến."},
        ]})
        db.session.commit()
        print(f"Provisioned {slug}: {len(charts)} charts", flush=True)


def main():
    cli = Path("/app/.venv/bin/superset")
    subprocess.run([str(cli), "db", "upgrade"], check=True)
    subprocess.run([str(cli), "init"], check=True)
    app = create_app()
    with app.app_context():
        create_assets(app)


if __name__ == "__main__":
    main()
