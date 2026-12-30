"""Chart query contexts and native dashboard layout; no Superset runtime imports."""

import json
from uuid import NAMESPACE_URL, uuid5


def asset_uuid(fingerprint, key):
    """Derive a stable asset identifier from the dashboard version and resource key."""
    return uuid5(NAMESPACE_URL, f"tlcn/retail-sales/{fingerprint}/{key}")


def chart_payload(spec, dataset_id):
    """Build matching Superset display parameters and query context for one chart."""
    date_column = spec["date_column"]
    row_limit = spec.get("row_limit", 10 if spec.get("groupby") else 10000)
    adhoc_filters = []
    column_filters = []
    sql_conditions = []
    for condition in spec.get("filters", []):
        if "sql" in condition:
            sql = condition["sql"]
            adhoc_filters.append(dict(clause="WHERE", expressionType="SQL", sqlExpression=sql))
            sql_conditions.append(f"({sql})")
        else:
            column_filters.append(condition)
            adhoc_filters.append(dict(
                clause="WHERE",
                expressionType="SIMPLE",
                subject=condition["col"],
                operator=condition["op"],
                comparator=condition.get("val"),
            ))

    metrics = [spec["metric"]] if "metric" in spec else spec.get("metrics", [])
    # A bar chart's groupby is its category axis; only a trend's groupby splits it into series.
    series = spec.get("groupby", []) if spec.get("x_axis") else []
    params = dict(
        datasource=f"{dataset_id}__table",
        viz_type=spec["viz"],
        time_range="No filter",
        granularity_sqla=date_column,
        adhoc_filters=adhoc_filters,
        row_limit=row_limit,
        color_scheme="dk_coupler",
        y_axis_format=spec.get("value_format", ",.0f"),
        show_legend=len(metrics) > 1 or bool(series),
    )
    if "y_bounds" in spec:
        params.update(truncateYAxis=True, y_axis_bounds=list(spec["y_bounds"]))
    query = dict(
        time_range="No filter",
        granularity=date_column,
        filters=column_filters,
        extras={"having": "", "where": " AND ".join(sql_conditions)},
        row_limit=row_limit,
    )
    if spec["viz"] == "table":
        if spec.get("query_mode") == "aggregate":
            groupby = spec["groupby"]
            sort_metric = spec.get("sort_metric", metrics[0])
            sort_asc = spec.get("sort_asc", False)
            params.update(
                query_mode="aggregate",
                groupby=groupby,
                metrics=metrics,
                timeseries_limit_metric=sort_metric,
                order_desc=not sort_asc,
                page_length=spec.get("page_length", 25),
                show_cell_bars=spec.get("cell_bars", False),
                table_timestamp_format="%d/%m/%Y",
            )
            query.update(columns=groupby, metrics=metrics, orderby=[[sort_metric, sort_asc]], is_timeseries=False)
        else:
            columns = spec["columns"]
            order = [[column, True] for column in spec.get("sort_by", [])]
            params.update(
                query_mode="raw",
                all_columns=columns,
                order_by_cols=[json.dumps(item) for item in order],
                page_length=spec.get("page_length", 25),
                include_search=spec.get("include_search", True),
                show_cell_bars=False,
                table_timestamp_format="%d/%m/%Y",
            )
            query.update(columns=columns, orderby=order, is_timeseries=False)
    elif spec["viz"] == "pivot_table_v2":
        groupby_rows = spec["groupby_rows"]
        groupby_columns = spec["groupby_columns"]
        all_columns = [*groupby_rows, *groupby_columns]
        params.update(
            groupbyRows=groupby_rows,
            groupbyColumns=groupby_columns,
            metrics=metrics,
            metricsLayout="COLUMNS",
            aggregateFunction="Sum",
            # With metrics in columns, the rightmost total would sum different KPIs.
            rowTotals=len(metrics) == 1,
            colTotals=True,
            rowSubTotals=True,
            colOrder="key_a_to_z",
            rowOrder="value_z_to_a",
            valueFormat=spec.get("value_format", ",.0f"),
            transposePivot=False,
            combineMetric=False,
        )
        query.update(
            columns=all_columns,
            metrics=metrics,
            orderby=[[col, True] for col in groupby_columns] + [[metrics[0], False]],
            is_timeseries=False,
        )
    elif spec["viz"] == "treemap_v2":
        groupby = spec["groupby"]
        metric = spec["metric"]
        params.update(
            groupby=groupby,
            metric=metric,
            show_labels=True,
            show_upper_labels=True,
            number_format=spec.get("value_format", ",.0f"),
            label_type="key_value",
        )
        query.update(columns=groupby, metrics=[metric], orderby=[[metric, False]], is_timeseries=False)
    elif spec["viz"] == "heatmap_v2":
        x, y, metric = spec["x_axis"], spec["y_axis"], spec["metric"]
        params.update(
            x_axis=x, groupby=y, metric=metric, linear_color_scheme="retailBlues",
            normalize_across=spec.get("normalize_across", "heatmap"),
            normalized="normalize_across" in spec,
            sort_x_axis="alpha_asc", sort_y_axis="alpha_asc", x_axis_time_format="%Y-%m",
            show_values=spec.get("show_values", True),
            bottom_margin="auto",
            left_margin="auto",
            show_legend=True,
        )
        query.update(columns=[x, y], metrics=[metric], orderby=[[x, True], [y, True]], is_timeseries=False)
    elif spec["viz"] == "waterfall":
        axis, metric = spec["x_axis"], spec["metric"]
        params.update(
            x_axis=axis, metric=metric, groupby=[], show_total=True, total_label="Lợi nhuận gộp",
            increase_label="Tăng", decrease_label="Giảm", x_ticks_layout=spec.get("x_ticks_layout", "auto"),
        )
        query.update(columns=[axis], metrics=[metric], orderby=[[axis, True]], is_timeseries=False)
    elif spec["viz"] == "big_number":
        # The headline is the last period, compared with the one before it, over a trend of every period.
        grain = spec.get("time_grain", "P1M")
        params.update(
            metric=spec["metric"], x_axis=date_column, time_grain_sqla=grain,
            compare_lag=1, compare_suffix=spec.get("compare_suffix", "so với tháng trước"),
            show_trend_line=True, start_y_axis_at_zero=True, show_timestamp=True,
            time_format=spec.get("time_format", "%m/%Y"),
            header_font_size=spec.get("header_font_size", 0.3), subheader_font_size=0.13,
        )
        query.update(
            metrics=[spec["metric"]],
            columns=[{
                "columnType": "BASE_AXIS", "sqlExpression": date_column, "label": date_column,
                "expressionType": "SQL", "timeGrain": grain,
            }],
            orderby=[[date_column, True]],
            is_timeseries=False,
        )
    elif "metric" in spec:
        params.update(
            metric=spec["metric"],
            subheader=spec.get("subheader", ""),
            header_font_size=spec.get("header_font_size", 0.44),
            subheader_font_size=spec.get("subheader_font_size", 0.16),
        )
        query.update(metrics=[spec["metric"]], columns=[], is_timeseries=False)
    else:
        params.update(metrics=spec["metrics"], groupby=[], show_value=spec.get("show_value", False))
        if spec.get("stack"):
            params["stack"] = "Stack"
        query.update(metrics=spec["metrics"])
        if spec.get("x_axis"):
            x_axis = spec["x_axis"]
            groupby = spec.get("groupby", [])
            params.update(
                x_axis=x_axis,
                groupby=groupby,
                orientation=spec.get("orientation", "vertical"),
                time_grain_sqla=None,
                sort_series_type="sum",
                sort_series_ascending=False,
            )
            query.update(columns=[x_axis, *groupby], is_timeseries=False, orderby=[[x_axis, True]])
        elif spec.get("groupby"):
            column = spec["groupby"][0]
            metric = spec["metrics"][0]
            orientation = spec.get("orientation", "horizontal")
            params.update(
                x_axis=column,
                orientation=orientation,
                time_grain_sqla=None,
                sort_series_type="sum",
                sort_series_ascending=False,
            )
            if orientation == "vertical":
                params["xAxisLabelRotation"] = spec.get("x_axis_label_rotation", 35)
            if spec.get("sort_by_axis"):
                params.update(x_axis_sort=column, x_axis_sort_asc=True)
            else:
                # Horizontal bars draw the first category at the bottom, so ascending puts the largest on top.
                params.update(x_axis_sort=metric, x_axis_sort_asc=orientation == "horizontal")
            query.update(columns=[column], is_timeseries=False, orderby=[[metric, False]])
        else:
            grain = spec.get("time_grain", "P1D")
            params.update(x_axis=date_column, time_grain_sqla=grain, rich_tooltip=True, markerEnabled=False)
            query.update(
                columns=[
                    {
                        "columnType": "BASE_AXIS",
                        "sqlExpression": date_column,
                        "label": date_column,
                        "expressionType": "SQL",
                        "timeGrain": grain,
                    }
                ],
                granularity=date_column,
                is_timeseries=False,
                orderby=[[date_column, True]],
                time_grain_sqla=grain,
            )
        if spec.get("series_order") == "name":
            params.update(sort_series_type="name", sort_series_ascending=True)
    context = dict(
        datasource={"id": dataset_id, "type": "table"},
        force=False,
        queries=[query],
        form_data=params,
        result_format="json",
        result_type="full",
    )
    return params, context


def _place_rows(position, parent_id, parents, rows, charts, offset):
    for row_index, row in enumerate(rows):
        if not row:
            continue
        items = charts[offset:offset + len(row)]
        offset += len(row)
        if all(chart.viz_type == "big_number_total" for chart in items):
            default_height = 16
        elif all(chart.viz_type == "big_number" for chart in items):
            default_height = 26
        elif all(chart.viz_type == "table" for chart in items):
            default_height = 76
        else:
            default_height = 38
        row_id = f"ROW-{parent_id}-{row_index}"
        position[parent_id]["children"].append(row_id)
        position[row_id] = dict(
            id=row_id,
            type="ROW",
            children=[],
            parents=parents,
            meta={"background": "BACKGROUND_TRANSPARENT"},
        )
        explicit_widths = [spec.get("width") if isinstance(spec, dict) else None for spec in row]
        fallback_width = 12 // len(items)
        for spec, chart in zip(row, items, strict=True):
            chart_id = f"CHART-{chart.id}"
            width = spec.get("width") if all(explicit_widths) and isinstance(spec, dict) else fallback_width
            height = spec.get("height", default_height) if isinstance(spec, dict) else default_height
            position[row_id]["children"].append(chart_id)
            position[chart_id] = dict(
                id=chart_id,
                type="CHART",
                children=[],
                parents=[*parents, row_id],
                meta=dict(
                    chartId=chart.id,
                    sliceName=chart.slice_name,
                    uuid=str(chart.uuid),
                    width=width,
                    height=height,
                ),
            )
    return offset


def layout(
    charts, *, title="Doanh thu bán lẻ",
    description="Đơn đặt theo ngày đặt. Doanh thu theo ngày ghi nhận. Tiền tính bằng triệu VND.",
    rows=None, tabs=None,
):
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}},
    }
    position["GRID_ID"]["children"].append("ROW-SCOPE")
    position["ROW-SCOPE"] = dict(
        id="ROW-SCOPE",
        type="ROW",
        children=["MARKDOWN-SCOPE"],
        parents=["ROOT_ID", "GRID_ID"],
        meta={"background": "BACKGROUND_TRANSPARENT"},
    )
    position["MARKDOWN-SCOPE"] = dict(
        id="MARKDOWN-SCOPE",
        type="MARKDOWN",
        children=[],
        parents=["ROOT_ID", "GRID_ID", "ROW-SCOPE"],
        meta={
            "code": description,
            "width": 12,
            "height": 8,
        },
    )
    if tabs:
        offset = _place_rows(position, "GRID_ID", ["ROOT_ID", "GRID_ID"], rows or (), charts, 0)
        tabs_id = "TABS-MAIN"
        position["GRID_ID"]["children"].append(tabs_id)
        position[tabs_id] = dict(
            id=tabs_id,
            type="TABS",
            children=[],
            parents=["ROOT_ID", "GRID_ID"],
            meta={},
        )
        for tab_index, (tab_title, tab_rows) in enumerate(tabs):
            tab_id = f"TAB-{tab_index}"
            position[tabs_id]["children"].append(tab_id)
            position[tab_id] = dict(
                id=tab_id,
                type="TAB",
                children=[],
                parents=["ROOT_ID", "GRID_ID", tabs_id],
                meta={"text": tab_title, "defaultText": tab_title, "placeholder": tab_title},
            )
            offset = _place_rows(position, tab_id, ["ROOT_ID", "GRID_ID", tabs_id, tab_id], tab_rows, charts, offset)
        return position

    rows = rows if rows is not None else (charts[:4], charts[4:5], charts[5:7], charts[7:])
    _place_rows(position, "GRID_ID", ["ROOT_ID", "GRID_ID"], rows, charts, 0)
    return position
