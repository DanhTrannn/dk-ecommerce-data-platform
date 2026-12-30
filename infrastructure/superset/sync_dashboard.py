"""Synchronize the Superset dashboards backed by the current Gold marts."""

import json
import os

from access_sync import find_retail_dashboard, sync_access_controls, sync_dashboard_roles, sync_rls_rules
from dashboard import asset_uuid, chart_payload, layout
from retail import DASHBOARD_ROLES, DASHBOARDS, DATASETS, SNAPSHOT_DATASETS
from sql_lab import configure_trino_tls, trino_tls_options


def trino_connection():
    from trino.dbapi import connect
    from trino.auth import BasicAuthentication

    return connect(
        host=os.environ.get("SUPERSET_TRINO_HOST", "trino"),
        port=int(os.environ.get("SUPERSET_TRINO_PORT", "8443")),
        user=os.environ.get("SUPERSET_TRINO_USER", "analytics_reader"),
        catalog="lakehouse",
        schema="gold",
        timezone="UTC",
        auth=BasicAuthentication(
            os.environ.get("SUPERSET_TRINO_USER", "analytics_reader"), os.environ["TRINO_READER_PASSWORD"]
        ),
        request_timeout=60,
        **trino_tls_options(),
    )


def check_datasets():
    connection = trino_connection()
    try:
        cursor = connection.cursor()
        for dataset in DATASETS.values():
            cursor.execute("SELECT * FROM (" + dataset.sql + ") gold LIMIT 1")
            cursor.fetchall()
    finally:
        connection.close()


def _time_filter(filter_id, name, targets, excluded):
    return {
        "id": filter_id,
        "type": "NATIVE_FILTER",
        "name": name,
        "filterType": "filter_time",
        "targets": targets,
        "defaultDataMask": {
            "extraFormData": {"time_range": "No filter"},
            "filterState": {"value": "No filter"},
        },
        "scope": {"rootPath": ["ROOT_ID"], "excluded": excluded},
        "controlValues": {},
    }


def _select_filter(filter_id, name, dataset_id, column, excluded, cascade_parent_ids=None):
    return {
        "id": filter_id,
        "type": "NATIVE_FILTER",
        "name": name,
        "filterType": "filter_select",
        "targets": [{"datasetId": dataset_id, "column": {"name": column}}],
        "defaultDataMask": {
            "extraFormData": {},
            "filterState": {},
            "ownState": {},
        },
        "cascadeParentIds": cascade_parent_ids or [],
        "scope": {"rootPath": ["ROOT_ID"], "excluded": excluded},
        "controlValues": {
            "enableEmptyFilter": False,
            "defaultToFirstItem": False,
            "multiSelect": True,
            "searchAllOptions": True,
            "inverseSelection": False,
        },
    }


def dashboard_date_filters(datasets, charts, definitions):
    """Exclude snapshot charts from the default date range."""
    targets = []
    for name, table in datasets.items():
        if name not in SNAPSHOT_DATASETS:
            targets.append({"datasetId": table.id, "column": {"name": DATASETS[name].date}})
    if not targets:
        return []

    excluded = []
    for chart, definition in zip(charts, definitions, strict=True):
        if definition["dataset"] in SNAPSHOT_DATASETS:
            excluded.append(chart.id)
    return [_time_filter("NATIVE_FILTER-date", "Khoảng ngày", targets, excluded)]


def _applies_to_chart(native_filter, definition):
    """Explicit chart selections take precedence over dataset-based defaults."""
    if native_filter.charts:
        return definition["key"] in native_filter.charts
    dataset = definition["dataset"]
    if native_filter.filter_type == "filter_time":
        return dataset not in SNAPSHOT_DATASETS
    return native_filter.column in DATASETS[dataset].columns


def dashboard_filters(datasets, charts, definitions, spec=None):
    """Build native filters and exclude charts outside each filter's scope."""
    filters = getattr(spec, "filters", ())
    if not filters:
        return dashboard_date_filters(datasets, charts, definitions)

    result = []
    for native_filter in filters:
        filter_id = f"NATIVE_FILTER-{native_filter.key}"
        is_time_filter = native_filter.filter_type == "filter_time"
        if not is_time_filter and native_filter.source not in datasets:
            continue

        excluded = []
        targets = []
        seen = set()
        for chart, definition in zip(charts, definitions, strict=True):
            if not _applies_to_chart(native_filter, definition):
                excluded.append(chart.id)
                continue
            dataset = definition["dataset"]
            if is_time_filter and dataset in datasets and dataset not in seen:
                targets.append({"datasetId": datasets[dataset].id, "column": {"name": DATASETS[dataset].date}})
                seen.add(dataset)

        if is_time_filter:
            if targets:
                result.append(_time_filter(filter_id, native_filter.name, targets, excluded))
            continue

        cascade_parent_ids = []
        if getattr(native_filter, "cascade_parent", ""):
            cascade_parent_ids.append(f"NATIVE_FILTER-{native_filter.cascade_parent}")
        select_filter = _select_filter(
            filter_id,
            native_filter.name,
            datasets[native_filter.source].id,
            native_filter.column,
            excluded,
            cascade_parent_ids,
        )
        result.append(select_filter)
    return result


DASHBOARD_CSS = """
.dashboard-content {
    --dk-bg: #eceff2;
    --dk-card: #ffffff;
    --dk-border: #d6dce5;
    --dk-text: #101828;
    --dk-muted: #667085;
    --dk-primary: #007fa8;
    --dk-success: #16852d;
    --dk-danger: #dc2626;
    --dk-radius: 10px;

    background-color: var(--dk-bg);
    color: var(--dk-text);
    font-family: Inter, system-ui, sans-serif;
}

/* Chart container */

.dashboard-content .dashboard-component-chart-holder {
    background: var(--dk-card);
    border: 1px solid var(--dk-border);
    border-radius: var(--dk-radius);
    box-shadow: none;
}

/* Chart titles */

.dashboard-content .chart-header {
    color: var(--dk-text);
    font-size: 14px;
    font-weight: 600;
    padding: 12px 16px;
}

/* KPI cards */

.dashboard-content [data-test-viz-type="big_number_total"],
.dashboard-content [data-test-viz-type="big_number"] {
    background: var(--dk-card);
    color: var(--dk-text);
    border-radius: var(--dk-radius);
    font-variant-numeric: tabular-nums;
}

.dashboard-content [data-test-viz-type="big_number_total"] .header-line,
.dashboard-content [data-test-viz-type="big_number"] .header-line {
    font-weight: 700;
    letter-spacing: -0.025em;
}

/* Tables */

.dashboard-content [data-test-viz-type="table"] table {
    width: 100%;
    border-collapse: separate;
    border-spacing: 0;
    font-size: 13px;
    font-variant-numeric: tabular-nums;
}

.dashboard-content [data-test-viz-type="table"] thead th {
    background: #f8fafc;
    color: var(--dk-muted);
    font-weight: 600;
    padding: 10px 14px;
    border-bottom: 1px solid var(--dk-border);
}

.dashboard-content [data-test-viz-type="table"] tbody td {
    padding: 10px 14px;
    border-bottom: 1px solid #e5e7eb;
}

.dashboard-content [data-test-viz-type="table"] tbody tr:hover {
    background: #f3f6f9;
}

.dashboard-content .ant-pagination:has(.ant-pagination-prev.ant-pagination-disabled):has(.ant-pagination-next.ant-pagination-disabled) {
    display: none;
}

/* Dashboard markdown */

.dashboard-content .dashboard-component-markdown {
    overflow: visible !important;
    height: auto !important;
}

.dashboard-content .dashboard-markdown h1 {
    color: var(--dk-text);
    font-size: 24px;
    font-weight: 700;
    letter-spacing: -0.025em;
}

.dashboard-content .dashboard-markdown h2 {
    color: var(--dk-text);
    font-size: 18px;
    font-weight: 600;
}

.dashboard-content .dashboard-markdown p {
    color: var(--dk-muted);
    font-size: 13px;
    line-height: 1.6;
}

/* Tabs */

.dashboard-content .ant-tabs-tab {
    font-size: 13px;
    font-weight: 500;
}

.dashboard-content .ant-tabs-tab-active .ant-tabs-tab-btn {
    color: var(--dk-primary);
}

.dashboard-content .ant-tabs-ink-bar {
    background: var(--dk-primary);
}

/* Focus accessibility */

.dashboard-content button:focus-visible {
    outline: 2px solid var(--dk-primary);
    outline-offset: 2px;
}

@media (max-width: 768px) {
  main div:has(> [data-test="dashboard-filters-panel"]):has(> [data-test="dashboard-header-wrapper"]) {
    grid-template-columns: 32px minmax(0, 1fr) !important;
  }
  [data-test="dashboard-filters-panel"] {
    position: relative;
    z-index: 100;
  }
  [data-test="dashboard-header-wrapper"] {
    position: relative;
    z-index: 10;
  }
  [data-test="dashboard-filters-panel"] [data-test="filter-bar"].open {
    position: fixed;
    width: min(320px, 88vw);
    inset: 0 auto 0 0;
    z-index: 1000;
    background-color: #ffffff;
    box-shadow: 0 12px 32px rgb(16 24 40 / 18%);
    overflow-y: auto;
  }
  [data-test="dashboard-filters-panel"] [data-test="filter-bar"].open [data-test="filterbar-action-buttons"] {
    position: sticky;
    bottom: 0;
    background-color: #ffffff;
    padding: 8px 0;
    border-top: 1px solid #d6dce5;
  }
  [data-test="dashboard-header-wrapper"] .header-with-actions,
  [data-test="dashboard-header-wrapper"] .title-panel > div {
    flex-wrap: wrap;
    max-width: 100%;
    min-width: 0;
  }
  .dashboard,
  .dashboard-content,
  .grid-container {
    max-width: 100% !important;
    overflow-x: hidden !important;
  }
  .dashboard-content .chart-header :is(.header-title, .slice-header, .editable-title) {
    font-size: 12px;
    white-space: normal;
    overflow-wrap: anywhere;
  }
  .dashboard:not(.dashboard--editing) .grid-row {
    display: flex !important;
    flex-direction: column !important;
    height: auto !important;
    gap: 12px;
  }
  .dashboard:not(.dashboard--editing) .grid-row > .dragdroppable,
  .dashboard:not(.dashboard--editing) .grid-row > .grid-column {
    width: 100% !important;
    max-width: 100% !important;
    flex: 0 0 100% !important;
  }
  .dashboard-content .dashboard-component-chart-holder {
    width: 100% !important;
    max-width: 100% !important;
    min-width: 0 !important;
  }
  .dashboard-content .dashboard-component-chart-holder :is(.ant-table-wrapper, .superset-legacy-chart-table, .table-responsive) {
    overflow-x: auto !important;
    max-width: 100% !important;
  }
}
"""

def sync_css_template(session, owner):
    from superset.models.core import CssTemplate

    name = "D&K Preset Teal"
    template = session.query(CssTemplate).filter_by(template_name=name).one_or_none()
    if template is None:
        template = CssTemplate(template_name=name, created_by=owner)
        session.add(template)
    template.css = DASHBOARD_CSS
    template.changed_by = owner


# From one star to five: red to green.
RATING_COLORS = ("#b91c1c", "#ea580c", "#facc15", "#65a30d", "#15803d")
BACKLOG_COLORS = (
    (("0–4 ngày", "backlog_0_4"), "#93c5fd"),
    (("5–8 ngày", "backlog_5_8"), "#f59e0b"),
    (("Từ 9 ngày", "backlog_9_plus"), "#b91c1c"),
)
# Order status: done in the brand color, open in gray, cancelled in amber, failed in red.
ORDER_STATUS_COLORS = (
    (("Hoàn tất", "completed_orders"), "#007FA8"),
    (("Đang xử lý", "processing_orders"), "#98A2B3"),
    (("Đã hủy", "cancelled_orders"), "#D97706"),
    (("Thất bại", "failed_orders"), "#DC2626"),
)
# A category keeps its color on every chart and dashboard.
CATEGORY_COLORS = {
    "Áo": "#007FA8", "Quần": "#E5AA16", "Đầm": "#8B397C", "Váy": "#14B8A6",
    "Áo khoác": "#16852D", "Giày": "#64748B", "Phụ kiện": "#6366F1", "Túi xách": "#DC2626",
}
COLUMN_LABELS = {
    "store_label": "Chi nhánh",
    "inventory_date": "Ngày snapshot",
    "sku": "SKU",
    "product_key": "Mã SP",
    "product_name": "Sản phẩm",
    "product_label": "Sản phẩm",
    "category_name": "Danh mục",
    "location": "Vị trí",
    "on_hand_qty": "Tồn kho",
    "days_of_cover": "Số ngày đủ bán",
    "stock_status": "Trạng thái tồn",
    "delivery_timeliness": "Tình trạng giao",
    "table_name": "Tên bảng",
    "live_rows": "Dòng hiệu lực",
    "deleted_rows": "Dòng xóa mềm",
    "last_ingested_at": "Ingest gần nhất",
    "last_committed_at": "Commit Gold gần nhất (VN)",
    "snapshot_count": "Số snapshot",
    "business_date": "Ngày nghiệp vụ đã đối soát",
    "verified_at": "Công bố lúc (VN)",
    "publication_status": "Trạng thái kỳ",
}


def sync_dashboard(session, database, owner, key, spec):
    """Reuse the current dashboard version or rebuild its datasets, charts and layout."""
    from superset.connectors.sqla.models import SqlaTable, SqlMetric, TableColumn
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    version = spec.fingerprint()
    identifier = asset_uuid("dashboard", key)
    dashboard = find_retail_dashboard(session, key)
    if dashboard is not None:
        metadata = json.loads(dashboard.json_metadata or "{}")
        if metadata.get("asset_fingerprint") == version:
            dashboard.css = DASHBOARD_CSS
            migrated_filters = False
            for entry in metadata.get("native_filter_configuration") or []:
                if "type" not in entry and entry.get("filterType"):
                    entry["type"] = "NATIVE_FILTER"
                    migrated_filters = True
            if migrated_filters:
                dashboard.json_metadata = json.dumps(metadata)
            return dashboard_result(dashboard, version, reused=True)

    definitions = spec.charts
    datasets = {}
    for name in dict.fromkeys(chart["dataset"] for chart in definitions):
        definition = DATASETS[name]
        table_id = asset_uuid(version, f"dataset-{name}")
        table = session.query(SqlaTable).filter_by(uuid=table_id).one_or_none()
        if table is not None:
            datasets[name] = table
            continue
        table = SqlaTable(
            table_name=f"retail_{name}_{version}",
            database=database,
            schema="gold",
            catalog="lakehouse",
            sql=definition.sql,
            main_dttm_col=definition.date,
            owners=[owner],
            uuid=table_id,
        )
        table.columns = [
            TableColumn(
                column_name=column,
                verbose_name=COLUMN_LABELS.get(column, column),
                type=kind,
                is_dttm=column == definition.date,
                groupby=True,
                filterable=True,
            )
            for column, kind in definition.columns.items()
        ]
        table.metrics = [
            SqlMetric(metric_name=metric, verbose_name=label, expression=expression, d3format=fmt)
            for metric, (label, expression, fmt) in definition.metrics.items()
        ]
        table.metrics.append(
            SqlMetric(metric_name="count", verbose_name="Số dòng mart", expression="COUNT(*)", d3format=",.0f")
        )
        session.add(table)
        datasets[name] = table
    session.flush()

    charts = []
    for definition in definitions:
        chart_id = asset_uuid(version, f"chart-{definition['key']}")
        chart = session.query(Slice).filter_by(uuid=chart_id).one_or_none()
        if chart is not None:
            charts.append(chart)
            continue
        dataset = datasets[definition["dataset"]]
        params, context = chart_payload(definition, dataset.id)
        chart = Slice(
            slice_name=definition["title"],
            datasource_id=dataset.id,
            datasource_type="table",
            datasource_name=dataset.table_name,
            viz_type=definition["viz"],
            params=json.dumps(params),
            query_context=json.dumps(context),
            owners=[owner],
            uuid=chart_id,
        )
        session.add(chart)
        charts.append(chart)
    session.flush()
    if dashboard is None:
        dashboard = Dashboard(slug=f"retail-{key}", owners=[owner])
        session.add(dashboard)
    dashboard.uuid = identifier
    dashboard.dashboard_title = spec.title
    dashboard.published = True
    dashboard.slices = charts
    dashboard.description = spec.description
    dashboard.css = DASHBOARD_CSS
    dashboard.position_json = json.dumps(layout(
        charts, title=spec.title, description=spec.description, rows=spec.rows, tabs=spec.tabs,
    ))
    dashboard.json_metadata = json.dumps({
        "native_filter_configuration": dashboard_filters(datasets, charts, definitions, spec=spec),
        "asset_fingerprint": version,
        "color_scheme": "dk_coupler",
        "label_colors": {
            "Giao đúng hạn": "#15803d",
            "on_time_shipments": "#15803d",
            "Giao trễ": "#b45309",
            "Vận đơn giao trễ": "#b45309",
            "late_shipments": "#b45309",
            "Thất bại": "#b91c1c",
            "Vận đơn thất bại": "#b91c1c",
            "failed_shipments": "#b91c1c",
            # Charts look colors up by metric name, so each rating and age bucket is keyed by both names.
            **{key: color for n, color in enumerate(RATING_COLORS, 1) for key in (f"{n} sao", f"rating_{n}")},
            **{key: color for keys, color in BACKLOG_COLORS for key in keys},
            **CATEGORY_COLORS,
            **{key: color for keys, color in ORDER_STATUS_COLORS for key in keys},
        },
        "refresh_frequency": 0,
        "cross_filters_enabled": False,
    })
    session.flush()
    return dashboard_result(dashboard, version, reused=False)


def dashboard_result(dashboard, version, *, reused):
    return {
        "title": dashboard.dashboard_title,
        "dashboard_id": dashboard.id,
        "url": f"/superset/dashboard/{dashboard.slug}/",
        "fingerprint": version,
        "charts": len(dashboard.slices),
        "reused": reused,
    }


def _parse_retail_table_name(table_name):
    if not table_name or not table_name.startswith("retail_"):
        return None
    name, sep, version = table_name.removeprefix("retail_").rpartition("_")
    if not sep or not name or len(version) != 24 or any(c not in "0123456789abcdef" for c in version):
        return None
    return name, version


def _is_repo_dataset(table):
    parsed = _parse_retail_table_name(table.table_name)
    if parsed is None:
        return False
    name, version = parsed
    return str(table.uuid) == str(asset_uuid(version, f"dataset-{name}"))


HISTORICAL_CHART_KEYS = frozenset({
    "ops_mart_state",
    "city_orders_total",
    "city_order_value_total",
    "city_net_revenue_total",
    "city_on_time_rate",
    "city_channel_sales",
    "city_orders_trend",
})


def _is_repo_chart(chart, chart_keys):
    parsed = _parse_retail_table_name(chart.datasource_name)
    if parsed is None:
        return False
    _, version = parsed
    chart_uuid = str(chart.uuid)
    return any(chart_uuid == str(asset_uuid(version, f"chart-{key}")) for key in chart_keys)


def _filter_target_dataset_ids(dashboards):
    """Collect datasets referenced by native filters, even when no chart uses them."""
    dataset_ids = set()
    for dashboard in dashboards:
        metadata = json.loads(dashboard.json_metadata or "{}")
        for native_filter in metadata.get("native_filter_configuration") or ():
            for target in native_filter.get("targets") or ():
                dataset_id = target.get("datasetId")
                if dataset_id is not None:
                    dataset_ids.add(dataset_id)
    return dataset_ids


def cleanup_stale_assets(session):
    """Remove only repository-owned charts and datasets that are no longer referenced."""
    from superset.connectors.sqla.models import RowLevelSecurityFilter, SqlaTable
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    all_dashboards = session.query(Dashboard).all()
    protected_chart_ids = set()
    for dashboard in all_dashboards:
        for chart in dashboard.slices:
            protected_chart_ids.add(chart.id)

    protected_dataset_ids = set()
    chart_keys = set(HISTORICAL_CHART_KEYS)
    for key, spec in DASHBOARDS.items():
        for definition in spec.charts:
            chart_keys.add(definition["key"])

        dashboard = find_retail_dashboard(session, key)
        if dashboard is None:
            continue
        for chart in dashboard.slices:
            protected_chart_ids.add(chart.id)
            if chart.datasource_id is not None:
                protected_dataset_ids.add(chart.datasource_id)

    removed_charts = 0
    for chart in session.query(Slice).filter(Slice.datasource_name.like("retail_%")).all():
        if chart.id not in protected_chart_ids and _is_repo_chart(chart, chart_keys):
            session.delete(chart)
            removed_charts += 1
    session.flush()

    # Only inspect surviving charts after the chart deletions have been flushed.
    for chart in session.query(Slice).all():
        if chart.datasource_id is not None:
            protected_dataset_ids.add(chart.datasource_id)
    protected_dataset_ids.update(_filter_target_dataset_ids(all_dashboards))

    stale_tables = []
    retail_tables = session.query(SqlaTable).filter(SqlaTable.table_name.like("retail_%")).all()
    for table in retail_tables:
        if table.id not in protected_dataset_ids and _is_repo_dataset(table):
            stale_tables.append(table)

    stale_table_ids = {table.id for table in stale_tables}
    if stale_table_ids:
        for rule in session.query(RowLevelSecurityFilter).all():
            rule.tables = [t for t in rule.tables if t.id not in stale_table_ids]
        session.flush()
    for table in stale_tables:
        session.delete(table)
    session.flush()
    return {"charts": removed_charts, "datasets": len(stale_tables)}


def sync():
    """Synchronize access before refreshing dashboards and removing unused assets."""
    from superset.app import create_app
    from superset import db, security_manager

    app = create_app()
    with app.app_context():
        from superset.models.core import Database

        # Commit permission changes independently so a mart outage cannot delay revocation.
        try:
            access_result = sync_access_controls(db.session, security_manager)
            db.session.commit()
        except BaseException:
            db.session.rollback()
            raise

        check_datasets()
        from flask import g
        from sqlalchemy.engine import URL

        owner = security_manager.find_user(username=os.environ.get("SUPERSET_ADMIN_USER", "admin"))
        if owner is None:
            raise ValueError("Initialize the Superset admin before synchronizing assets")
        g.user = owner
        try:
            database = db.session.query(Database).filter_by(database_name="Retail Lakehouse (read only)").one_or_none()
            if database is None:
                database = Database(
                    database_name="Retail Lakehouse (read only)",
                    sqlalchemy_uri=URL.create(
                        "trino",
                        username=os.environ.get("SUPERSET_TRINO_USER", "analytics_reader"),
                        host=os.environ.get("SUPERSET_TRINO_HOST", "trino"),
                        port=int(os.environ.get("SUPERSET_TRINO_PORT", "8443")),
                        password=os.environ["TRINO_READER_PASSWORD"],
                        database="lakehouse/gold",
                    ).render_as_string(hide_password=False),
                    allow_dml=False,
                    allow_ctas=False,
                    allow_cvas=False,
                    allow_file_upload=False,
                    allow_run_async=False,
                )
                db.session.add(database)
            database.expose_in_sqllab = False
            configure_trino_tls(database)
            db.session.flush()
            sync_css_template(db.session, owner)
            dashboards = {
                key: sync_dashboard(db.session, database, owner, key, spec)
                for key, spec in DASHBOARDS.items()
            }
            cleanup = cleanup_stale_assets(db.session)
            role_names = {"Admin"}
            for store_id in access_result["managed_stores"]:
                role_names.add(f"bi_store_{store_id}")
            for roles in DASHBOARD_ROLES.values():
                role_names.update(roles)
            role_map = {name: security_manager.find_role(name) for name in role_names}
            sync_rls_rules(
                db.session,
                role_map,
                store_ids=set(access_result["managed_stores"]),
            )
            sync_dashboard_roles(db.session, role_map)
            db.session.commit()
            return {**dashboards["sales"], "dashboards": dashboards, "access": access_result, "cleanup": cleanup}
        except BaseException:
            db.session.rollback()
            raise


if __name__ == "__main__":
    print("SUPERSET_RESULT " + json.dumps(sync(), ensure_ascii=False), flush=True)
