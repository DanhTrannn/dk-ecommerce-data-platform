"""Synchronize the Superset dashboards backed by the current Gold marts."""

import json
import os

from access_sync import find_retail_dashboard, sync_access_controls, sync_dashboard_roles, sync_rls_rules
from dashboard import asset_uuid, chart_payload, layout
from retail import DASHBOARD_ROLES, DASHBOARDS, DATASETS, SNAPSHOT_DATASETS


def trino_tls_options():
    return {"http_scheme": "https", "verify": os.environ["TRINO_CA_FILE"]}


def configure_trino_tls(database):
    extra = json.loads(database.extra or "{}")
    connect_args = extra.setdefault("engine_params", {}).setdefault("connect_args", {})
    connect_args.update(trino_tls_options())
    database.extra = json.dumps(extra)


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
    targets = [
        {"datasetId": table.id, "column": {"name": DATASETS[name].date}}
        for name, table in datasets.items()
        if name not in SNAPSHOT_DATASETS
    ]
    if not targets:
        return []
    excluded = [
        chart.id for chart, definition in zip(charts, definitions, strict=True)
        if definition["dataset"] in SNAPSHOT_DATASETS
    ]
    return [_time_filter("NATIVE_FILTER-date", "Khoảng ngày", targets, excluded)]


def dashboard_filters(datasets, charts, definitions, spec=None):
    filters = getattr(spec, "filters", ()) if spec is not None else ()
    if not filters:
        return dashboard_date_filters(datasets, charts, definitions)
    result = []
    for f in filters:
        filter_id = f"NATIVE_FILTER-{f.key}"
        if f.filter_type == "filter_time":
            included_datasets = dict.fromkeys(
                d["dataset"] for d in definitions
                if (d["key"] in f.charts if f.charts else d["dataset"] not in SNAPSHOT_DATASETS)
            )
            targets = [
                {"datasetId": datasets[name].id, "column": {"name": DATASETS[name].date}}
                for name in included_datasets if name in datasets
            ]
            if not targets:
                continue
            excluded = [
                chart.id for chart, d in zip(charts, definitions, strict=True)
                if (d["key"] not in f.charts if f.charts else d["dataset"] in SNAPSHOT_DATASETS)
            ]
            result.append(_time_filter(filter_id, f.name, targets, excluded))
        else:
            source = f.source
            if source not in datasets:
                continue
            excluded = [
                chart.id for chart, d in zip(charts, definitions, strict=True)
                if (d["key"] not in f.charts if f.charts else f.column not in DATASETS[d["dataset"]].columns)
            ]
            cascade_parent_ids = (
                [f"NATIVE_FILTER-{f.cascade_parent}"] if getattr(f, "cascade_parent", "") else []
            )
            result.append(
                _select_filter(filter_id, f.name, datasets[source].id, f.column, excluded, cascade_parent_ids)
            )
    return result


DASHBOARD_CSS = """
/* D&K Analytics | Modern Retail BI | Superset 6.1 | Slate Light theme */
.dashboard,
[data-test="dashboard-filters-panel"] {
  --dk-bg: #f8fafc;
  --dk-card: #ffffff;
  --dk-fg: #0f172a;
  --dk-muted: #64748b;
  --dk-border: #e2e8f0;
  --dk-input: #cbd5e1;
  --dk-secondary: #f1f5f9;
  --dk-primary: #1e3a8a;
  --dk-primary-fg: #ffffff;
  --dk-ring: #93c5fd;
  --dk-success: #15803d;
  --dk-warning: #b45309;
  --dk-danger: #b91c1c;
  --dk-info: #2563eb;
  --dk-radius: 12px;
  --dk-control-radius: 7px;
  --dk-shadow: 0 1px 2px rgb(24 24 27 / 5%);
  --dk-shadow-hover: 0 3px 10px rgb(24 24 27 / 7%);
  --dk-font: Inter, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
  font-family: var(--dk-font);
  color: var(--dk-fg);
  background-color: var(--dk-bg);
}

.dashboard:not(.dashboard--editing) .dashboard-content,
.dashboard:not(.dashboard--editing) .grid-container {
  background-color: var(--dk-bg);
}
.dashboard .dashboard-header {
  background-color: var(--dk-card);
  border-bottom: 1px solid var(--dk-border);
}
.dashboard .dashboard-header :is(h1, .dynamic-title, .editable-title) {
  color: var(--dk-fg);
  font-weight: 650;
  letter-spacing: -0.035em;
}
.dashboard .dashboard-header h1 { font-size: 23px; line-height: 1.3; }

.dashboard:not(.dashboard--editing) .dashboard-component-chart-holder {
  background-color: var(--dk-card) !important;
  border-radius: var(--dk-radius) !important;
  box-shadow: inset 0 0 0 1px var(--dk-border), var(--dk-shadow);
  transition: box-shadow 150ms ease;
}
.dashboard:not(.dashboard--editing) .dashboard-component-chart-holder:hover {
  box-shadow: inset 0 0 0 1px var(--dk-input), var(--dk-shadow-hover);
}
.dashboard .chart-header :is(.header-title, .slice-header, .editable-title) {
  color: var(--dk-fg);
  font-weight: 600;
  font-size: 13px;
  letter-spacing: -0.012em;
  line-height: 1.45;
}
.dashboard .chart-header .header-title a { color: inherit; }
.dashboard .chart-header .header-title a:hover { text-decoration: underline; }
.dashboard .chart-header .ant-btn { border-radius: 6px; }
.dashboard .chart-header .ant-btn-text:not(:disabled):hover {
  background-color: var(--dk-secondary);
}

.dashboard :is(.superset-legacy-chart-big-number, .superset-chart-big-number) .header-line {
  font-family: var(--dk-font);
  font-weight: 650;
  font-variant-numeric: tabular-nums;
  letter-spacing: -0.045em;
  line-height: 1.16;
}
.dashboard :is(.superset-legacy-chart-big-number, .superset-chart-big-number) .subheader-line {
  font-weight: 450;
  font-variant-numeric: tabular-nums;
  letter-spacing: -0.01em;
}
.dashboard .chart-container :is(.header-line, .subheader-line) {
  font-variant-numeric: tabular-nums;
}

.dashboard:not(.dashboard--editing) .dashboard-component-tabs {
  box-shadow: none;
}
.dashboard .dashboard-component-tabs > .ant-tabs > .ant-tabs-nav {
  background-color: var(--dk-card);
  border-radius: var(--dk-control-radius);
}
.dashboard .dashboard-component-tabs .ant-tabs-tab {
  font-weight: 500;
  color: var(--dk-muted);
  transition: color 150ms ease;
}
.dashboard .dashboard-component-tabs .ant-tabs-tab:hover,
.dashboard .dashboard-component-tabs .ant-tabs-tab-active .ant-tabs-tab-btn {
  color: var(--dk-fg);
}
.dashboard .dashboard-component-tabs .ant-tabs-tab-active .ant-tabs-tab-btn {
  font-weight: 600;
  text-shadow: none;
}
.dashboard .dashboard-component-tabs .ant-tabs-ink-bar {
  background-color: var(--dk-primary);
  border-radius: 2px 2px 0 0;
}

[data-test="dashboard-filters-panel"] {
  background-color: var(--dk-card);
  color: var(--dk-fg);
}
[data-test="dashboard-filters-panel"] :is(label, .ant-form-item-label > label) {
  font-size: 12px;
  font-weight: 550;
}
[data-test="dashboard-filters-panel"] :is(h3, h4) {
  font-weight: 650;
  letter-spacing: -0.02em;
}
[data-test="dashboard-filters-panel"] .ant-select:not(.ant-select-disabled) .ant-select-selector,
[data-test="dashboard-filters-panel"] :is(.ant-input, .ant-picker):not(:disabled):not(.ant-picker-disabled) {
  border-color: var(--dk-input);
  border-radius: var(--dk-control-radius);
  background-color: var(--dk-card);
  box-shadow: none;
}
[data-test="dashboard-filters-panel"] .ant-select:not(.ant-select-disabled):hover .ant-select-selector,
[data-test="dashboard-filters-panel"] :is(.ant-input, .ant-picker):not(:disabled):not(.ant-picker-disabled):hover {
  border-color: var(--dk-ring);
}
[data-test="dashboard-filters-panel"] .ant-select-focused:not(.ant-select-disabled) .ant-select-selector,
[data-test="dashboard-filters-panel"] :is(.ant-input:focus, .ant-picker-focused) {
  border-color: var(--dk-ring);
  box-shadow: 0 0 0 2px rgb(161 161 170 / 25%);
}
[data-test="dashboard-filters-panel"] .ant-select-selection-placeholder,
[data-test="dashboard-filters-panel"] .ant-input::placeholder {
  color: var(--dk-muted);
}
[data-test="dashboard-filters-panel"] .ant-select-selection-item {
  font-weight: 500;
}
[data-test="dashboard-filters-panel"] .ant-select-multiple .ant-select-selection-item {
  border-radius: 5px;
  background-color: var(--dk-secondary);
  border-color: var(--dk-border);
}

:is(.dashboard .dashboard-header, [data-test="dashboard-filters-panel"]) .ant-btn {
  border-radius: var(--dk-control-radius);
  font-weight: 550;
  box-shadow: none;
}
:is(.dashboard .dashboard-header, [data-test="dashboard-filters-panel"]) .ant-btn-primary:not(.ant-btn-dangerous):not(:disabled):not(.ant-btn-disabled):not(.ant-btn-loading) {
  background-color: var(--dk-primary);
  color: var(--dk-primary-fg);
  border-color: var(--dk-primary);
}
:is(.dashboard .dashboard-header, [data-test="dashboard-filters-panel"]) .ant-btn-primary:not(.ant-btn-dangerous):not(:disabled):not(.ant-btn-disabled):not(.ant-btn-loading):hover {
  background-color: #1e40af;
  border-color: #1e40af;
}
:is(.dashboard .dashboard-header, [data-test="dashboard-filters-panel"]) .ant-btn-default:not(.ant-btn-dangerous):not(:disabled):not(.ant-btn-disabled):not(.ant-btn-loading):hover {
  background-color: var(--dk-secondary);
  border-color: var(--dk-input);
  color: var(--dk-fg);
}
:is(.dashboard, [data-test="dashboard-filters-panel"]) :is(button, a, [role="button"], input, [tabindex]):focus-visible {
  outline: 2px solid var(--dk-ring);
  outline-offset: 2px;
}

.dashboard .dashboard-component-chart-holder table {
  font-size: 12px;
  font-variant-numeric: tabular-nums;
  border-collapse: separate;
  border-spacing: 0;
}
.dashboard .dashboard-component-chart-holder table thead th {
  background-color: var(--dk-secondary);
  color: #52525b;
  font-weight: 600;
  border-bottom: 1px solid var(--dk-border);
}
.dashboard .dashboard-component-chart-holder table tbody td {
  border-bottom: 1px solid var(--dk-border);
  line-height: 1.45;
}
.dashboard .dashboard-component-chart-holder table tbody tr:hover {
  outline: 1px solid var(--dk-input);
  outline-offset: -1px;
}
.dashboard .dashboard-component-chart-holder .ant-pagination .ant-pagination-item {
  border-radius: 6px;
}
.dashboard .dashboard-component-chart-holder .ant-pagination .ant-pagination-item-active {
  border-color: var(--dk-primary);
}
.dashboard .dashboard-component-chart-holder .ant-pagination .ant-pagination-item-active a {
  color: var(--dk-primary);
  font-weight: 600;
}

.dashboard .dashboard-component-markdown {
  overflow: visible !important;
  height: auto !important;
}
.dashboard .dashboard-component-markdown :is(h1, h2, h3),
.dashboard .dashboard-component-header :is(h1, h2, h3) {
  font-family: var(--dk-font);
  font-weight: 650;
  letter-spacing: -0.025em;
  line-height: 1.3;
  color: var(--dk-fg);
}
.dashboard .dashboard-component-markdown h1 { font-size: 22px; }
.dashboard .dashboard-component-markdown h2 { font-size: 17px; }
.dashboard .dashboard-component-markdown h3 { font-size: 14px; }
.dashboard .dashboard-component-markdown p {
  font-size: 13px;
  line-height: 1.6;
}
.dashboard .dashboard-component-markdown a {
  color: var(--dk-info);
  text-underline-offset: 3px;
}
.dashboard .dashboard-component-markdown hr { border: 0; border-top: 1px solid var(--dk-border); }
.dashboard .dashboard-component-markdown :is(code, pre) {
  font-family: "IBM Plex Mono", ui-monospace, monospace;
  border-radius: 5px;
}
.dashboard .dashboard-component-markdown pre {
  background-color: var(--dk-secondary);
  padding: 12px;
  overflow: auto;
}

.dashboard .dashboard-component-chart-holder .ant-empty-description {
  color: var(--dk-muted);
  font-size: 12px;
}
.dashboard .dashboard-component-chart-holder .ant-skeleton-content :is(.ant-skeleton-title, .ant-skeleton-paragraph > li) {
  border-radius: 5px;
}
.dashboard .dashboard-component-chart-holder .ant-alert {
  border-radius: var(--dk-control-radius);
}

.dashboard { scrollbar-color: #d4d4d8 transparent; }
.dashboard ::-webkit-scrollbar-thumb { background-color: #d4d4d8; border-radius: 8px; }
.dashboard ::-webkit-scrollbar-track { background-color: transparent; }
@media (max-width: 768px) {
  main div:has(> [data-test="dashboard-filters-panel"]):has(> [data-test="dashboard-header-wrapper"]) {
    grid-template-columns: 32px minmax(0, 1fr) !important;
  }
  [data-test="dashboard-filters-panel"]:has([data-test="filter-bar"].open) {
    position: relative;
    z-index: 100;
  }
  [data-test="dashboard-filters-panel"] [data-test="filter-bar"].open {
    position: fixed;
    width: min(320px, 88vw);
    inset: 0 auto 0 0;
    z-index: 1000;
    background-color: var(--dk-card, #ffffff);
    box-shadow: 0 12px 32px rgb(15 23 42 / 18%);
    overflow-y: auto;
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
  .dashboard .dashboard-header h1 { font-size: 19px; }
  .dashboard .chart-header :is(.header-title, .slice-header, .editable-title) { font-size: 12px; }
  .dashboard { --dk-radius: 9px; }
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
  .dashboard .dashboard-component-chart-holder {
    width: 100% !important;
    max-width: 100% !important;
    min-width: 0 !important;
  }
  .dashboard .dashboard-component-chart-holder :is(.ant-table-wrapper, .superset-legacy-chart-table, .table-responsive) {
    overflow-x: auto !important;
    max-width: 100% !important;
  }
}
@media (prefers-reduced-motion: reduce) {
  .dashboard .dashboard-component-chart-holder,
  .dashboard .dashboard-component-tabs .ant-tabs-tab { transition: none; }
}
"""


def sync_css_template(session, owner):
    from superset.models.core import CssTemplate

    name = "D&K Slate Light"
    template = session.query(CssTemplate).filter_by(template_name=name).one_or_none()
    if template is None:
        template = CssTemplate(template_name=name, created_by=owner)
        session.add(template)
    template.css = DASHBOARD_CSS
    template.changed_by = owner


def sync_dashboard(session, database, owner, key, spec):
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
            legacy_filters = [
                entry for entry in metadata.get("native_filter_configuration") or []
                if "type" not in entry and entry.get("filterType")
            ]
            for entry in legacy_filters:
                entry["type"] = "NATIVE_FILTER"
            if legacy_filters:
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
                column_name=column, type=kind, is_dttm=column == definition.date, groupby=True, filterable=True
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
        "color_scheme": "retailMuted",
        "label_colors": {
            "Giao đúng hạn": "#15803d",
            "on_time_shipments": "#15803d",
            "Giao trễ": "#b45309",
            "Vận đơn giao trễ": "#b45309",
            "late_shipments": "#b45309",
            "Thất bại": "#b91c1c",
            "Vận đơn thất bại": "#b91c1c",
            "failed_shipments": "#b91c1c",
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
    from superset.connectors.sqla.models import RowLevelSecurityFilter, SqlaTable
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    all_dashboards = session.query(Dashboard).all()
    active_dashboards = [
        d for key in DASHBOARDS
        if (d := find_retail_dashboard(session, key)) is not None
    ]
    active_chart_ids = {chart.id for d in active_dashboards for chart in d.slices}
    active_dataset_ids = {
        chart.datasource_id for d in active_dashboards for chart in d.slices
        if chart.datasource_id is not None
    }
    referenced_chart_ids = {
        chart.id for d in all_dashboards for chart in d.slices
    }
    protected_chart_ids = active_chart_ids | referenced_chart_ids
    chart_keys = HISTORICAL_CHART_KEYS | {chart["key"] for spec in DASHBOARDS.values() for chart in spec.charts}

    removed_charts = 0
    for chart in session.query(Slice).filter(Slice.datasource_name.like("retail_%")).all():
        if chart.id not in protected_chart_ids and _is_repo_chart(chart, chart_keys):
            session.delete(chart)
            removed_charts += 1
    session.flush()

    referenced_dataset_ids = {
        chart.datasource_id for chart in session.query(Slice).all()
        if chart.datasource_id is not None
    }
    filter_dataset_ids = _filter_target_dataset_ids(all_dashboards)
    protected_dataset_ids = active_dataset_ids | referenced_dataset_ids | filter_dataset_ids
    stale_tables = [
        table for table in session.query(SqlaTable).filter(SqlaTable.table_name.like("retail_%")).all()
        if table.id not in protected_dataset_ids and _is_repo_dataset(table)
    ]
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
                    expose_in_sqllab=False,
                    allow_dml=False,
                    allow_ctas=False,
                    allow_cvas=False,
                    allow_file_upload=False,
                    allow_run_async=False,
                )
                db.session.add(database)
            configure_trino_tls(database)
            db.session.flush()
            sync_css_template(db.session, owner)
            dashboards = {
                key: sync_dashboard(db.session, database, owner, key, spec)
                for key, spec in DASHBOARDS.items()
            }
            cleanup = cleanup_stale_assets(db.session)
            role_map = {
                name: security_manager.find_role(name)
                for name in {
                    "Admin",
                    *(f"bi_store_{sid}" for sid in access_result["managed_stores"]),
                    *(role for roles in DASHBOARD_ROLES.values() for role in roles),
                }
            }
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
