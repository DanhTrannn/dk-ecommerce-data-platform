import hashlib
import json
import os
from dataclasses import asdict, dataclass, replace
from datetime import date, timedelta
from types import SimpleNamespace

from dashboard import chart_payload, layout
from sales import COLUMNS, DATE_COLUMNS, METRICS, ONLINE_STORE, channel_sql, chart_specs, dataset_sql

SNAPSHOT_DATASETS = frozenset(
    {"inventory", "store_inventory", "lakehouse_layers", "gold_marts", "gold_snapshots", "gold_publication", "bronze_health"}
)
MILLION_VND = "(triệu VND)"
# Last day of the generated history (YYYY-MM-DD). When set, the business dashboards report that history only:
# later rows come from scenario runs, and stock snapshots are taken on that day instead of the last built one.
HISTORY_END = date.fromisoformat(os.environ["SUPERSET_HISTORY_END"]) if os.environ.get("SUPERSET_HISTORY_END") else None
COHORT_ACTIVITY_MONTH = "date_add('month', months_since_first_order, cohort_month)"
OPERATIONS_DATASETS = frozenset({"lakehouse_layers", "gold_marts", "bronze_health", "gold_snapshots", "gold_publication"})
# Store, product and staff names are unique, so labels carry no key.
STORE_LABEL_SQL = (
    "CASE WHEN store_key IS NOT NULL THEN coalesce(store_name, 'Cửa hàng') "
    f"WHEN channel = 'online' THEN '{ONLINE_STORE}' "
    "ELSE 'Điểm bán chưa xác định' END"
)
STAFF_LABEL_SQL = (
    "CASE WHEN sales_staff_key IS NOT NULL THEN coalesce(sales_staff_name, 'Nhân viên') "
    "ELSE 'Không rõ nhân viên' END"
)
TIMELINESS_SQL = (
    "CASE delivery_timeliness WHEN 'on_time' THEN 'Đúng hạn' WHEN 'late' THEN 'Trễ hạn' "
    "WHEN 'not_shipped' THEN 'Chưa giao' ELSE delivery_timeliness END"
)
RESTOCK_STATUSES = "'Hết hàng', 'Đủ bán tối đa 14 ngày'"
STOCK_STATUS_SQL = (
    "CASE WHEN on_hand_qty = 0 THEN 'Hết hàng' "
    "WHEN days_of_cover IS NULL THEN 'Không có bán trong 28 ngày' "
    "WHEN days_of_cover <= 14 THEN 'Đủ bán tối đa 14 ngày' "
    "ELSE 'Đủ bán trên 14 ngày' END"
)


@dataclass(frozen=True)
class FilterSpec:
    key: str
    name: str
    filter_type: str
    column: str = ""
    source: str = ""
    charts: tuple = ()
    cascade_parent: str = ""


@dataclass(frozen=True)
class Dataset:
    sql: str
    date: str
    columns: dict
    metrics: dict


@dataclass(frozen=True)
class DashboardSpec:
    title: str
    description: str
    rows: tuple = ()
    filters: tuple = ()
    tabs: tuple = ()

    @property
    def all_rows(self):
        """Keep top-level rows first, then follow the configured tab order."""
        rows = list(self.rows)
        for _, tab_rows in self.tabs:
            rows.extend(tab_rows)
        return tuple(rows)

    @property
    def charts(self):
        """Attach the dataset date column to each chart in layout order."""
        charts = []
        for row in self.all_rows:
            for chart in row:
                dataset = DATASETS[chart["dataset"]]
                charts.append({**chart, "date_column": dataset.date})
        return charts

    def fingerprint(self):
        """Identify the data, charts and layout that determine whether a dashboard can be reused."""
        charts = self.charts
        datasets = {chart["dataset"]: asdict(DATASETS[chart["dataset"]]) for chart in charts}
        placeholders = [
            SimpleNamespace(id=i, uuid=i, slice_name=chart["title"], viz_type=chart["viz"])
            for i, chart in enumerate(charts)
        ]
        definition = {
            "dashboard": asdict(self), "datasets": datasets,
            "chart_payloads": [chart_payload(chart, 0) for chart in charts],
            "layout": layout(
                placeholders, title=self.title, description=self.description,
                rows=self.rows, tabs=self.tabs,
            ),
        }
        snapshot_datasets = SNAPSHOT_DATASETS.intersection(datasets)
        if snapshot_datasets:
            definition["date_filter_excludes"] = sorted(snapshot_datasets)
        return hashlib.sha256(json.dumps(definition, sort_keys=True).encode()).hexdigest()[:24]


def sums(**labels):
    return {key: (label, f"SUM({key})", ",.0f") for key, label in labels.items()}


def ratio(label, numerator, denominator):
    return label, f"CAST({numerator} AS double) / NULLIF({denominator}, 0)", ".1%"


def history_cut(day):
    """Return a predicate keeping the days of the generated history, or every day when no end is set."""
    return f"{day} <= DATE '{HISTORY_END}'" if HISTORY_END else "TRUE"


def full_weeks(day):
    """Return a filter dropping the last week when the history ends inside it, so no week is partial."""
    if not HISTORY_END:
        return []
    next_day = HISTORY_END + timedelta(days=1)
    week_start = next_day - timedelta(days=next_day.weekday())
    return [{"sql": f"{day} < DATE '{week_start}'"}] if week_start <= HISTORY_END else []


def within_history(definition):
    return replace(definition, sql=f"SELECT * FROM ({definition.sql}) history WHERE {history_cut(definition.date)}")


def _inventory_source():
    """Return stock per position on the last history day, built like mart_inventory_current for its as-of day."""
    if not HISTORY_END:
        return "lakehouse.gold.bi_mart_inventory_current"
    day = f"DATE '{HISTORY_END}'"
    return (
        "(SELECT f.inventory_date, f.location_type, f.store_key, s.store_name, v.sku, p.product_name, p.category_name, "
        "f.closing_qty AS on_hand_qty, f.closing_value_vnd AS stock_value_vnd, "
        "CASE WHEN r.sold_28d > 0 THEN f.closing_qty / (r.sold_28d / 28e0) END AS days_of_cover "
        "FROM lakehouse.gold.bi_fact_inventory_daily f "
        "LEFT JOIN (SELECT position_key, sum(sold_online_qty + sold_pos_qty) AS sold_28d "
        "FROM lakehouse.gold.bi_fact_inventory_daily WHERE NOT _is_deleted "
        f"AND inventory_date > date_add('day', -28, {day}) AND inventory_date <= {day} GROUP BY 1) r "
        "ON r.position_key = f.position_key "
        "LEFT JOIN (SELECT * FROM lakehouse.gold.bi_dim_store WHERE NOT _is_deleted) s ON s.store_key = f.store_key "
        "LEFT JOIN (SELECT * FROM lakehouse.gold.bi_dim_variant WHERE NOT _is_deleted) v ON v.variant_key = f.variant_key "
        "LEFT JOIN (SELECT * FROM lakehouse.gold.bi_dim_product WHERE NOT _is_deleted) p ON p.product_key = f.product_key "
        f"WHERE NOT f._is_deleted AND f.inventory_date = {day})"
    )


def in_millions(metrics):
    """Divide the metrics labelled in millions of VND, so money reads in one unit everywhere."""
    return {
        key: (label, f"CAST({expression} AS double) / 1e6", fmt) if label.endswith(MILLION_VND) else (label, expression, fmt)
        for key, (label, expression, fmt) in metrics.items()
    }


def _bronze_health_sql():
    tables = (
        "orders", "order_items", "payments", "refunds",
        "customers", "inventory_transactions", "shipments", "return_requests",
    )
    selects = [
        f"SELECT current_date AS snapshot_date, '{t}' AS table_name, "
        f"count_if(NOT _is_deleted) AS live_rows, count_if(_is_deleted) AS deleted_rows, "
        f"format_datetime(max(_ingested_at) AT TIME ZONE 'Asia/Ho_Chi_Minh', 'yyyy-MM-dd HH:mm') AS last_ingested_at "
        f"FROM lakehouse.bronze.{t}"
        for t in tables
    ]
    return "(" + " UNION ALL ".join(selects) + ") bronze_health"


def _gold_snapshots_sql():
    marts = (
        "mart_cancellations_daily", "mart_coupon_daily", "mart_customer_cohort_monthly",
        "mart_customer_value", "mart_delivery_daily", "mart_fulfilment_backlog_daily",
        "mart_inventory_current", "mart_inventory_health_daily", "mart_orders_daily",
        "mart_pos_hourly", "mart_product_sales_daily", "mart_returns_daily",
        "mart_reviews_daily", "mart_sales_daily",
    )
    selects = [
        f"SELECT current_date AS snapshot_date, '{m}' AS table_name, "
        f"format_datetime(max(committed_at) AT TIME ZONE 'Asia/Ho_Chi_Minh', 'yyyy-MM-dd HH:mm') AS last_committed_at, "
        f"count(*) AS snapshot_count FROM lakehouse.gold.\"{m}$snapshots\""
        for m in marts
    ]
    return "(" + " UNION ALL ".join(selects) + ") gold_snapshots"


def dataset(table, date, metrics, *, source=None, **columns):
    relation = source or "lakehouse.gold.bi_mart_" + table
    columns = {date: "DATE", **columns}
    return Dataset(f"SELECT {', '.join(columns)} FROM {relation}", date, columns, metrics)


DATASETS = {
    name: Dataset(
        dataset_sql(name).replace(" FROM ", f", {STORE_LABEL_SQL} AS store_label FROM ", 1),
        DATE_COLUMNS[name],
        {**columns, "store_label": "VARCHAR"},
        {key: value for key, value in METRICS.items() if key in columns},
    )
    for name, columns in COLUMNS.items()
}
order_status = sums(
    completed_orders="Hoàn tất", cancelled_orders="Đã hủy",
    failed_orders="Thất bại", processing_orders="Đang xử lý",
)
orders = DATASETS["orders"]
DATASETS["orders"] = Dataset(
    orders.sql.replace(" FROM ", f", {', '.join(order_status)} FROM ", 1),
    orders.date, {**orders.columns, **dict.fromkeys(order_status, "BIGINT")}, {**orders.metrics, **order_status},
)
sales_ds = DATASETS["sales"]
DATASETS["sales"] = Dataset(
    sales_ds.sql.replace(
        " FROM ", ", date_format(revenue_date, '%Y-%m') AS revenue_month, recognized_orders FROM ", 1,
    ),
    sales_ds.date,
    {**sales_ds.columns, "revenue_month": "VARCHAR", "recognized_orders": "BIGINT"},
    {**sales_ds.metrics, **sums(recognized_orders="Số đơn ghi nhận")},
)
products = DATASETS["products"]
DATASETS["products"] = Dataset(
    products.sql.replace(" FROM ", ", refund_vnd FROM ", 1),
    products.date,
    {**products.columns, "refund_vnd": "BIGINT"},
    {
        **products.metrics,
        "product_net_revenue": ("Doanh thu thuần (triệu VND)", "SUM(revenue_vnd) - SUM(refund_vnd)", ",.0f"),
        "gross_margin": ratio("Biên lợi nhuận gộp", "SUM(gross_profit_vnd)", "SUM(revenue_vnd) - SUM(refund_vnd)"),
    },
)
DATASETS.update(
    product_analysis=dataset(
        "product_sales_daily", "revenue_date",
        {
            **sums(quantity="Số lượng bán", refund_vnd="Tiền hoàn (triệu VND)"),
            "product_net_revenue": DATASETS["products"].metrics["product_net_revenue"],
            "gross_profit_vnd": DATASETS["products"].metrics["gross_profit_vnd"],
            "gross_margin": DATASETS["products"].metrics["gross_margin"],
        },
        source=(
            "(SELECT revenue_date, date_format(revenue_date, '%Y-%m') AS revenue_month, "
            f"{channel_sql()} AS channel, store_key, "
            f"{STORE_LABEL_SQL} AS store_label, "
            "product_key, product_name, "
            "coalesce(product_name, 'Sản phẩm') AS product_label, "
            "category_name, quantity, revenue_vnd, refund_vnd, gross_profit_vnd "
            "FROM lakehouse.gold.bi_mart_product_sales_daily) product_analysis"
        ),
        revenue_month="VARCHAR", channel="VARCHAR", store_key="BIGINT", store_label="VARCHAR",
        product_key="BIGINT", product_name="VARCHAR", product_label="VARCHAR", category_name="VARCHAR",
        quantity="BIGINT", revenue_vnd="BIGINT", refund_vnd="BIGINT", gross_profit_vnd="BIGINT",
    ),
    profit_bridge=dataset(
        "sales_daily", "revenue_date", sums(profit_delta="Biến động (triệu VND)"),
        source=(
            f"(SELECT revenue_date, {channel_sql()} AS channel, {STORE_LABEL_SQL} AS store_label, "
            "gross_revenue_vnd, discount_vnd, refund_vnd, cogs_vnd, returned_cogs_vnd "
            "FROM lakehouse.gold.bi_mart_sales_daily) sales CROSS JOIN UNNEST("
            "ARRAY['1. Doanh thu', '2. Giảm giá', '3. Hoàn tiền', '4. Giá vốn', '5. Hàng trả'], "
            "ARRAY[gross_revenue_vnd, -discount_vnd, -refund_vnd, -cogs_vnd, returned_cogs_vnd]"
            ") AS steps(profit_step, profit_delta)"
        ),
        channel="VARCHAR", store_label="VARCHAR", profit_step="VARCHAR", profit_delta="BIGINT",
    ),
    refunds=dataset("sales_daily", "revenue_date", sums(refund_vnd="Hoàn tiền (triệu VND)"), refund_vnd="BIGINT"),
    cancellations=dataset(
        "cancellations_daily", "order_date", sums(cancelled_orders="Đơn hủy"),
        source="(SELECT order_date, coalesce(cancel_reason, 'Chưa rõ') AS cancel_reason, cancelled_orders "
        "FROM lakehouse.gold.bi_mart_cancellations_daily) cancelled",
        cancel_reason="VARCHAR", cancelled_orders="BIGINT",
    ),
    returns=dataset(
        "returns_daily", "request_date", sums(quantity="Số lượng yêu cầu đổi/trả"),
        product_name="VARCHAR", action_type="VARCHAR", quantity="BIGINT",
    ),
    delivery=dataset(
        "delivery_daily", "end_date", {
            "on_time_rate": ratio("Tỷ lệ giao đúng hạn", "SUM(on_time_shipments)", "SUM(delivered_shipments)"),
            **sums(
                on_time_shipments="Giao đúng hạn",
                delivered_shipments="Vận đơn đã giao",
                failed_shipments="Thất bại",
            ),
            "late_shipments": ("Giao trễ", "SUM(delivered_shipments) - SUM(on_time_shipments)", ",.0f"),
        },
        source=(
            "(SELECT end_date, date_format(date_trunc('week', end_date), '%Y-%m-%d') AS end_week, "
            "coalesce(city_name, 'Chưa rõ') AS city_name, payment_method, on_time_shipments, delivered_shipments, "
            "failed_shipments "
            "FROM lakehouse.gold.bi_mart_delivery_daily) delivery"
        ),
        end_week="VARCHAR", city_name="VARCHAR", payment_method="VARCHAR",
        on_time_shipments="BIGINT", delivered_shipments="BIGINT", failed_shipments="BIGINT",
    ),
    backlog=dataset(
        "fulfilment_backlog_daily", "backlog_date", {
            f"backlog_{key}": (
                label,
                f"CAST(SUM(CASE WHEN age_bucket_days = '{bucket}' THEN orders ELSE 0 END) AS double) "
                "/ NULLIF(COUNT(DISTINCT backlog_date), 0)",
                ",.0f",
            )
            for key, label, bucket in [
                ("0_4", "0–4 ngày", "0-4"), ("5_8", "5–8 ngày", "5-8"), ("9_plus", "Từ 9 ngày", "9+"),
            ]
        },
        stage="VARCHAR", age_bucket_days="VARCHAR", orders="BIGINT",
    ),
    inventory=dataset(
        "inventory_current", "inventory_date", {
            **sums(stock_value_vnd="Giá trị tồn (triệu VND)"),
            "out_of_stock_skus": ("Số SKU hết hàng", "COUNT_IF(on_hand_qty = 0)", ",.0f"),
            "restock_skus": ("SKU cần bổ sung", f"COUNT_IF(stock_status IN ({RESTOCK_STATUSES}))", ",.0f"),
        },
        source="(SELECT inventory_date, coalesce(store_name, 'Kho trung tâm') AS location, category_name, sku, "
        "product_name, on_hand_qty, round(days_of_cover, 1) AS days_of_cover, stock_value_vnd, "
        f"{STOCK_STATUS_SQL} AS stock_status FROM {_inventory_source()} current_stock) stock",
        location="VARCHAR", category_name="VARCHAR", sku="VARCHAR", product_name="VARCHAR", on_hand_qty="BIGINT",
        days_of_cover="DOUBLE", stock_value_vnd="BIGINT", stock_status="VARCHAR",
    ),
    stock_health=dataset(
        "inventory_health_daily", "inventory_date", {
            "out_of_stock_rate": ratio(
                "Tỷ lệ vị trí × SKU hết hàng", "SUM(variants_out_of_stock)",
                "SUM(variants_in_stock) + SUM(variants_out_of_stock)",
            ),
        },
        source=(
            "(SELECT inventory_date, CASE WHEN location_type = 'central_warehouse' THEN 'Kho trung tâm' "
            "ELSE coalesce(store_name, 'Cửa hàng') END AS location, category_name, "
            "variants_in_stock, variants_out_of_stock "
            "FROM lakehouse.gold.bi_mart_inventory_health_daily) stock_health"
        ),
        location="VARCHAR", category_name="VARCHAR", variants_in_stock="BIGINT", variants_out_of_stock="BIGINT",
    ),
    pos=dataset(
        "pos_hourly", "order_date", sums(orders="Đơn POS", revenue_vnd="Doanh thu sau giảm giá (triệu VND)"),
        source=(
            "(SELECT order_date, date_format(order_date, '%Y-%m') AS order_month, order_hour, store_key, "
            "coalesce(store_name, 'Cửa hàng') AS store_label, "
            f"sales_staff_key, {STAFF_LABEL_SQL} AS staff_label, orders, revenue_vnd "
            "FROM lakehouse.gold.bi_mart_pos_hourly) pos"
        ),
        order_month="VARCHAR", order_hour="INTEGER", store_key="BIGINT", store_label="VARCHAR",
        sales_staff_key="BIGINT", staff_label="VARCHAR", orders="BIGINT", revenue_vnd="BIGINT",
    ),
    cohort=dataset(
        "customer_cohort_monthly", "cohort_month", {
            "retention_rate": ratio("Tỷ lệ hoạt động", "MAX(active_customers)", "MAX(cohort_size)"),
        },
        source="(SELECT cohort_month, date_format(cohort_month, '%Y-%m') AS first_order_month, "
        "months_since_first_order, active_customers, "
        "MAX(CASE WHEN months_since_first_order = 0 THEN active_customers END) OVER (PARTITION BY cohort_month) "
        "AS cohort_size FROM lakehouse.gold.bi_mart_customer_cohort_monthly "
        f"WHERE {history_cut(COHORT_ACTIVITY_MONTH)}) cohorts",
        first_order_month="VARCHAR", months_since_first_order="BIGINT", active_customers="BIGINT", cohort_size="BIGINT",
    ),
    customers=dataset(
        "customer_value", "first_order_date", {
            "repeat_rate": ratio("Tỷ lệ khách mua lặp lại", "COUNT_IF(is_repeat_customer)", "COUNT(*)"),
        },
        source="(SELECT first_order_date, date_format(first_order_date, '%Y-%m') AS first_order_month, "
        "is_repeat_customer FROM lakehouse.gold.bi_mart_customer_value) customer_value",
        first_order_month="VARCHAR", is_repeat_customer="BOOLEAN",
    ),
    coupons=dataset(
        "coupon_daily", "order_date", sums(
            orders="Số đơn đặt dùng coupon",
            recognized_orders="Số đơn ghi nhận dùng coupon",
            discount_vnd="Tổng giảm giá đơn đặt (triệu VND)",
            recognized_discount_vnd="Giảm giá đơn ghi nhận (triệu VND)",
            cancelled_discount_vnd="Giảm giá đơn hủy (triệu VND)",
        ),
        source=(
            "(SELECT order_date, date_format(order_date, '%Y-%m') AS order_month, "
            "coalesce(sale_event, 'Ngày thường') AS sale_event, coupon_code, "
            "orders, recognized_orders, discount_vnd, recognized_discount_vnd, cancelled_discount_vnd "
            "FROM lakehouse.gold.bi_mart_coupon_daily) coupons"
        ),
        order_month="VARCHAR", sale_event="VARCHAR", coupon_code="VARCHAR",
        orders="BIGINT", recognized_orders="BIGINT",
        discount_vnd="BIGINT", recognized_discount_vnd="BIGINT", cancelled_discount_vnd="BIGINT",
    ),
    reviews=dataset(
        "reviews_daily", "review_date", {
            **sums(reviews="Số đánh giá", **{f"rating_{n}": f"{n} sao" for n in range(1, 6)}),
            "avg_rating": (
                "Điểm trung bình (1–5)",
                "CAST(SUM(rating_1 + rating_2 * 2 + rating_3 * 3 + rating_4 * 4 + rating_5 * 5) AS double) "
                "/ NULLIF(SUM(reviews), 0)",
                ".2f",
            ),
        },
        source=(
            f"(SELECT review_date, product_key, product_name, {TIMELINESS_SQL} AS delivery_timeliness, "
            "reviews, rating_1, rating_2, rating_3, rating_4, rating_5 FROM lakehouse.gold.bi_mart_reviews_daily) reviews"
        ),
        product_key="BIGINT", product_name="VARCHAR", delivery_timeliness="VARCHAR",
        reviews="BIGINT", **dict.fromkeys((f"rating_{n}" for n in range(1, 6)), "BIGINT"),
    ),
    store_pos=dataset(
        "pos_hourly", "order_date", sums(orders="Số đơn POS", revenue_vnd="Doanh thu POS (triệu VND)"),
        source=(
            "(SELECT order_date, store_key, "
            "coalesce(store_name, 'Cửa hàng') AS store_label, "
            f"order_hour, sales_staff_key, {STAFF_LABEL_SQL} AS staff_label, orders, revenue_vnd "
            "FROM lakehouse.gold.bi_mart_pos_hourly) store_pos"
        ),
        store_key="BIGINT", store_label="VARCHAR", order_hour="INTEGER",
        sales_staff_key="BIGINT", staff_label="VARCHAR", orders="BIGINT", revenue_vnd="BIGINT",
    ),
    store_inventory=dataset(
        "inventory_current", "inventory_date", sums(stock_value_vnd="Giá trị tồn (triệu VND)"),
        source="(SELECT inventory_date, store_key, "
        "coalesce(store_name, 'Cửa hàng') AS store_label, "
        "category_name, sku, product_name, on_hand_qty, round(days_of_cover, 1) AS days_of_cover, stock_value_vnd, "
        f"{STOCK_STATUS_SQL} AS stock_status FROM {_inventory_source()} current_stock "
        "WHERE location_type = 'store') store_stock",
        store_key="BIGINT", store_label="VARCHAR", category_name="VARCHAR", sku="VARCHAR", product_name="VARCHAR",
        on_hand_qty="BIGINT", days_of_cover="DOUBLE", stock_value_vnd="BIGINT", stock_status="VARCHAR",
    ),
    store_stock_health=dataset(
        "inventory_health_daily", "inventory_date", {
            "out_of_stock_rate": ratio(
                "Tỷ lệ hết hàng", "SUM(variants_out_of_stock)",
                "SUM(variants_in_stock) + SUM(variants_out_of_stock)",
            ),
        },
        source="(SELECT inventory_date, store_key, store_name, category_name, variants_in_stock, variants_out_of_stock "
        "FROM lakehouse.gold.bi_mart_inventory_health_daily WHERE location_type = 'store') store_health",
        store_key="BIGINT", store_name="VARCHAR", category_name="VARCHAR",
        variants_in_stock="BIGINT", variants_out_of_stock="BIGINT",
    ),
    lakehouse_layers=dataset(
        "information_schema_tables", "snapshot_date", sums(table_count="Số bảng"),
        source=(
            "(SELECT current_date AS snapshot_date, table_schema, count(*) AS table_count "
            "FROM lakehouse.information_schema.tables "
            "WHERE table_schema IN ('staging', 'bronze', 'silver', 'gold') "
            "GROUP BY 1, 2) lakehouse_layers"
        ),
        table_schema="VARCHAR", table_count="BIGINT",
    ),
    gold_marts=dataset(
        "information_schema_tables", "snapshot_date", sums(mart_count="Số mart"),
        source=(
            "(SELECT current_date AS snapshot_date, substr(table_name, 4) AS table_name, 1 AS mart_count "
            "FROM lakehouse.information_schema.tables "
            "WHERE table_schema = 'gold' AND table_type = 'VIEW' AND starts_with(table_name, 'bi_mart_')) gold_marts"
        ),
        table_name="VARCHAR", mart_count="INTEGER",
    ),
    bronze_health=dataset(
        "bronze_health", "snapshot_date", sums(live_rows="Dòng còn hiệu lực", deleted_rows="Dòng xóa mềm"),
        source=_bronze_health_sql(),
        table_name="VARCHAR", live_rows="BIGINT", deleted_rows="BIGINT", last_ingested_at="VARCHAR",
    ),
    gold_snapshots=dataset(
        "gold_snapshots", "snapshot_date", sums(snapshot_count="Số snapshot"),
        source=_gold_snapshots_sql(),
        table_name="VARCHAR", last_committed_at="VARCHAR", snapshot_count="BIGINT",
    ),
    gold_publication=dataset(
        "gold_publication", "business_date", {},
        source=(
            "(SELECT business_date, format_datetime(verified_at AT TIME ZONE 'Asia/Ho_Chi_Minh', "
            "'yyyy-MM-dd HH:mm') AS verified_at, "
            "CASE WHEN business_date < CAST(current_timestamp AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) - INTERVAL '1' DAY "
            "THEN 'Trễ hơn một ngày' ELSE 'Đã đối soát' END AS publication_status "
            "FROM lakehouse.gold._bi_publication) gold_publication"
        ),
        verified_at="VARCHAR", publication_status="VARCHAR",
    ),
)

DATASETS = {name: replace(definition, metrics=in_millions(definition.metrics)) for name, definition in DATASETS.items()}
if HISTORY_END:
    DATASETS = {
        name: definition if name in OPERATIONS_DATASETS else within_history(definition)
        for name, definition in DATASETS.items()
    }

STORE_SCOPED_DATASETS = ("store_pos", "store_inventory", "store_stock_health")

DASHBOARD_ROLES = {
    "executive": ("bi_admin",),
    "sales": ("bi_admin", "bi_sales_manager"),
    "pos": ("bi_admin", "bi_sales_manager"),
    "my_store": ("bi_admin", "bi_store_manager"),
    "inventory": ("bi_admin", "bi_inventory_manager"),
    "operations": ("bi_admin", "bi_operations_manager"),
    "customers": ("bi_admin", "bi_marketing_manager"),
    "platform_ops": ("bi_admin", "bi_system_admin"),
}


def chart(key, title, source, viz, **options):
    return {"key": key, "title": title, "dataset": source, "viz": viz, **options}


def gold_publication_chart(key):
    return chart(key, "Kỳ Gold đang phục vụ BI", "gold_publication", "table",
                 columns=["business_date", "verified_at", "publication_status"], row_limit=1, height=16)


def bar(key, title, source, group, *metrics, **options):
    return chart(key, title, source, "echarts_timeseries_bar", groupby=[group], metrics=list(metrics), **options)


def trend(key, title, source, *metrics, stack=False, **options):
    viz = "echarts_timeseries_bar" if stack else "echarts_timeseries_line"
    return chart(key, title, source, viz, metrics=list(metrics), stack=stack, **options)


def kpi(key, title, source, metric, subheader, **options):
    return chart(key, title, source, "big_number_total", metric=metric, subheader=subheader, **options)


def kpi_trend(key, title, source, metric, **options):
    """Show the last month of a metric, its change on the month before, and its monthly trend."""
    return chart(key, title, source, "big_number", metric=metric, **options)


def heatmap(key, title, source, x, y, metric, **options):
    return chart(key, title, source, "heatmap_v2", x_axis=x, y_axis=y, metric=metric, **options)


def backlog_chart(stage, title):
    return trend(
        stage, title, "backlog", "backlog_0_4", "backlog_5_8", "backlog_9_plus", stack=True,
        filters=[{"col": "stage", "op": "==", "val": stage}, *full_weeks("backlog_date")], series_order="name",
        time_grain="P1W",
    )


sales = [{**spec, "filters": full_weeks("revenue_date")} if spec["key"] == "trend" else spec for spec in chart_specs()]
STORES_ONLY = [{"col": "location", "op": "!=", "val": "Kho trung tâm"}]
DASHBOARDS = {
    "sales": DashboardSpec(
        "Doanh thu bán lẻ",
        "Đơn theo ngày đặt. Doanh thu theo ngày ghi nhận và tiền hoàn theo ngày hoàn. Tiền tính bằng triệu VND. "
        "Kênh và Điểm bán lọc cả dashboard. Danh mục lọc các biểu đồ sản phẩm.",
        tabs=(
            ("Tổng quan", (
                (
                    kpi("orders", "Số đơn đặt", "orders", "orders", "Đơn · ngày đặt · theo bộ lọc"),
                    kpi("order_value", "Giá trị đặt hàng", "orders", "order_value_vnd", "Triệu VND · ngày đặt · theo bộ lọc"),
                    kpi("net_revenue", "Doanh thu thuần", "sales", "net_revenue_vnd", "Triệu VND · ngày ghi nhận · theo bộ lọc"),
                    kpi("gross_profit", "Lợi nhuận gộp", "sales", "gross_profit_vnd", "Triệu VND · ngày ghi nhận · theo bộ lọc"),
                ),
                (
                    {**sales[4], "width": 7, "height": 38},
                    chart("profit_bridge", "Từ doanh thu hàng hóa đến lợi nhuận gộp", "profit_bridge",
                          "waterfall", x_axis="profit_step", metric="profit_delta", x_ticks_layout="45°", width=5, height=38),
                ),
                (trend("order_status", "Số đơn theo tuần đặt và trạng thái", "orders", *order_status, stack=True,
                       time_grain="P1W", filters=full_weeks("order_date"), height=32),),
            )),
            ("Điểm bán & danh mục", (
                (
                    {**sales[5], "width": 4, "height": 34},
                    {**sales[6], "groupby": ["store_label"], "width": 8, "height": 34},
                ),
                (
                    {**sales[7], "width": 6, "height": 40},
                    bar("category_sales", "Doanh thu thuần theo danh mục (triệu VND)",
                        "products", "category_name", "product_net_revenue",
                        orientation="vertical", x_axis_label_rotation=30, width=6, height=40),
                ),
                (chart("category_margin", "Doanh thu, lãi gộp và biên lợi nhuận theo danh mục", "products", "table",
                       query_mode="aggregate", groupby=["category_name"],
                       metrics=["product_net_revenue", "gross_profit_vnd", "gross_margin"],
                       sort_metric="product_net_revenue", cell_bars=True, include_search=False,
                       row_limit=100, height=52),),
            )),
            ("Chi tiết", (
                (
                    trend("sales_pivot", "Doanh thu thuần theo tháng và điểm bán (triệu VND)", "product_analysis",
                          "product_net_revenue", stack=True, x_axis="revenue_month", groupby=["store_label"],
                          row_limit=1000, height=40),
                ),
                (
                    heatmap("sales_store_category_heatmap", "Lãi gộp theo điểm bán và danh mục (triệu VND)",
                            "product_analysis", "category_name", "store_label", "gross_profit_vnd",
                            value_format=",.0f", normalize_across="y", row_limit=1000, height=50),
                ),
                (
                    bar("product_detail", "Top 15 sản phẩm: Doanh thu thuần và Lãi gộp (triệu VND)", "product_analysis",
                        "product_label", "product_net_revenue", "gross_profit_vnd",
                        orientation="horizontal", row_limit=15, height=60),
                ),
                (
                    bar("product_refund_top", "Top 15 sản phẩm có tiền hoàn cao nhất (triệu VND)", "product_analysis",
                        "product_label", "refund_vnd",
                        orientation="horizontal", row_limit=15, height=56),
                ),
                (
                    chart("product_detail_table", "Bảng chi tiết sản phẩm (sắp xếp theo doanh thu thuần)",
                          "product_analysis", "table", query_mode="aggregate",
                          groupby=["product_key", "product_name", "category_name"],
                          metrics=["product_net_revenue", "gross_profit_vnd", "refund_vnd", "gross_margin", "quantity"],
                          sort_metric="product_net_revenue", sort_asc=False, row_limit=500, height=56),
                ),
            )),
        ),
        filters=(
            FilterSpec("date", "Khoảng ngày", "filter_time"),
            FilterSpec("channel", "Kênh", "filter_select", "channel", "orders"),
            FilterSpec("store_label", "Điểm bán", "filter_select", "store_label", "orders"),
            FilterSpec("category_name", "Danh mục", "filter_select", "category_name", "product_analysis"),
        ),
    ),
    "executive": DashboardSpec(
        "Tổng quan điều hành",
        "Mỗi thẻ là tháng gần nhất so với tháng trước. Doanh thu theo ngày ghi nhận, đơn theo ngày đặt, giao hàng "
        "theo ngày kết thúc giao, tồn kho tại ngày snapshot.",
        (
            (
                kpi_trend("exec_net_revenue", "Doanh thu thuần · triệu VND", "sales", "net_revenue_vnd"),
                kpi_trend("exec_gross_profit", "Lãi gộp · triệu VND", "sales", "gross_profit_vnd"),
                kpi_trend("exec_orders", "Đơn đặt", "orders", "orders"),
                kpi_trend("exec_on_time", "Giao đúng hạn · toàn chuỗi", "delivery", "on_time_rate", value_format=".1%"),
            ),
            ({**sales[4], "width": 8, "height": 40}, {**sales[5], "width": 4, "height": 40}),
            (
                {**trend("exec_pivot", "Doanh thu thuần theo tháng và điểm bán (triệu VND)", "sales", "net_revenue_vnd",
                         stack=True, x_axis="revenue_month", groupby=["store_label"], row_limit=1000), "width": 8,
                 "height": 42},
                {**bar("exec_stock_value", "Tồn tại cửa hàng, ngày snapshot (triệu VND)", "inventory", "location",
                       "stock_value_vnd", orientation="horizontal", filters=STORES_ONLY, row_limit=100),
                 "width": 4, "height": 42},
            ),
        ),
        filters=(
            FilterSpec("date", "Khoảng ngày", "filter_time",
                       charts=("exec_net_revenue", "exec_gross_profit", "exec_orders", "exec_on_time",
                               "trend", "channel", "exec_pivot")),
            FilterSpec("channel", "Kênh", "filter_select", "channel", "sales",
                       charts=("exec_net_revenue", "exec_gross_profit", "exec_orders", "trend", "channel", "exec_pivot")),
            FilterSpec("store_label", "Điểm bán", "filter_select", "store_label", "sales",
                       charts=("exec_net_revenue", "exec_gross_profit", "exec_orders", "trend", "channel", "exec_pivot")),
        ),
    ),
    "operations": DashboardSpec(
        "Vận hành đơn hàng",
        "Giao vận theo ngày kết thúc giao (tỷ lệ đúng hạn tính từ tổng sau lọc). "
        "Tồn đọng theo từng ngày. Hủy đơn theo ngày đặt; đổi/trả theo ngày yêu cầu; hoàn tiền theo ngày hoàn.",
        (),
        tabs=(
            (
                "Giao vận",
                (
                    (
                        trend(
                            "delivery_pivot",
                            "Vận đơn giao đúng hạn, giao trễ và thất bại theo tuần kết thúc giao",
                            "delivery",
                            "on_time_shipments",
                            "late_shipments",
                            "failed_shipments",
                            stack=True,
                            x_axis="end_week",
                            filters=full_weeks("end_date"),
                            row_limit=1000,
                            height=44,
                        ),
                    ),
                    (
                        bar("on_time", "Tỷ lệ giao đúng hạn theo thành phố", "delivery", "city_name",
                            "on_time_rate", value_format=".1%", y_bounds=(0, 1), show_value=True,
                            orientation="horizontal", row_limit=100, height=40),
                    ),
                ),
            ),
            (
                "Đơn tồn đọng",
                (
                    ({**backlog_chart("awaiting_dispatch", "Đơn chờ xuất kho theo tuổi (bình quân mỗi ngày, theo tuần)"),
                      "height": 56},
                     {**backlog_chart("in_delivery", "Đơn đang giao theo tuổi (bình quân mỗi ngày, theo tuần)"),
                      "height": 56}),
                ),
            ),
            (
                "Hủy & đổi trả",
                (
                    (bar("cancel_reasons", "Top lý do hủy đơn", "cancellations", "cancel_reason",
                         "cancelled_orders", height=42),
                     bar("returned_products", "Top sản phẩm theo số lượng yêu cầu đổi/trả", "returns",
                         "product_name", "quantity", orientation="horizontal", height=44)),
                    (trend("refunds", "Tiền hoàn theo tuần hoàn thành công (triệu VND)", "refunds",
                           "refund_vnd", value_format=",.1f", time_grain="P1W", filters=full_weeks("revenue_date"),
                           height=40),),
                ),
            ),
        ),
        filters=(
            FilterSpec("date", "Khoảng ngày", "filter_time"),
            FilterSpec("city_name", "[Giao vận] Thành phố", "filter_select", "city_name", "delivery",
                       charts=("on_time", "delivery_pivot")),
            FilterSpec("payment_method", "[Giao vận] Thanh toán", "filter_select", "payment_method", "delivery",
                       charts=("on_time", "delivery_pivot")),
            FilterSpec("age_bucket_days", "[Tồn đọng] Tuổi đơn", "filter_select", "age_bucket_days", "backlog",
                       charts=("awaiting_dispatch", "in_delivery")),
            FilterSpec("cancel_reason", "[Hủy & trả] Lý do hủy", "filter_select", "cancel_reason", "cancellations",
                       charts=("cancel_reasons",)),
            FilterSpec("action_type", "[Hủy & trả] Loại đổi/trả", "filter_select", "action_type", "returns",
                       charts=("returned_products",)),
        ),
    ),
    "inventory": DashboardSpec(
        "Tồn kho và bổ sung hàng",
        "Tồn và số ngày đủ bán chụp tại ngày snapshot. Cần bổ sung là SKU hết hàng hoặc chỉ đủ bán tối đa 14 ngày.",
        (),
        tabs=(
            (
                "Tồn hiện tại",
                (
                    (kpi("inv_stock_value_total", "Tổng giá trị tồn", "inventory", "stock_value_vnd",
                         "Triệu VND · toàn chuỗi"),
                     kpi("inv_store_stock_value", "Tồn tại cửa hàng", "inventory", "stock_value_vnd",
                         "Triệu VND · không gồm kho trung tâm", filters=STORES_ONLY),
                     kpi("inv_restock_skus", "SKU cần bổ sung", "inventory", "restock_skus", "Vị trí × SKU"),
                     kpi("inv_out_of_stock_total", "Tỷ lệ hết hàng", "stock_health", "out_of_stock_rate",
                         "Vị trí × SKU · theo bộ lọc ngày", value_format=".1%")),
                    (chart(
                        "inventory_pivot",
                        "Cơ cấu giá trị tồn theo vị trí và danh mục (triệu VND)",
                        "inventory",
                        "treemap_v2",
                        groupby=["location", "category_name"],
                        metric="stock_value_vnd",
                        row_limit=1000,
                        height=44,
                    ),),
                    (bar("stock_value", "Giá trị tồn tại cửa hàng (triệu VND)", "inventory", "location",
                         "stock_value_vnd", orientation="horizontal", filters=STORES_ONLY, row_limit=100,
                         width=6, height=36),
                     bar("restock_by_location", "SKU cần bổ sung theo vị trí", "inventory", "location",
                         "restock_skus", orientation="horizontal", row_limit=100, width=6, height=36)),
                ),
            ),
            (
                "Chi tiết tồn kho",
                (
                    (chart("low_stock", "Chi tiết SKU theo vị trí, lượng tồn và số ngày đủ bán", "inventory", "table",
                           columns=["sku", "product_name", "location", "on_hand_qty", "days_of_cover", "stock_status", "category_name", "inventory_date"],
                           sort_by=["days_of_cover", "on_hand_qty", "sku", "location"], row_limit=100),),
                ),
            ),
        ),
        filters=(
            FilterSpec("date", "Khoảng ngày (tỷ lệ hết hàng)", "filter_time"),
            FilterSpec("location", "Vị trí", "filter_select", "location", "inventory"),
            FilterSpec("category_name", "Danh mục", "filter_select", "category_name", "inventory"),
            FilterSpec("stock_status", "Trạng thái tồn", "filter_select", "stock_status", "inventory"),
        ),
    ),
    "my_store": DashboardSpec(
        "Cửa hàng của tôi",
        "Dữ liệu tự động lọc theo chi nhánh được gán (RLS). "
        "POS theo ngày bán; tồn kho theo ngày snapshot.",
        (),
        tabs=(
            (
                "Bán hàng & Tổng quan",
                (
                    (chart(
                        "store_scope",
                        "Chi nhánh đang xem & ngày snapshot",
                        "store_inventory",
                        "table",
                        query_mode="aggregate",
                        groupby=["store_label", "inventory_date"],
                        metrics=["stock_value_vnd"],
                        page_length=10,
                        height=36,
                        row_limit=10,
                    ),),
                    (chart("store_pos_revenue", "Doanh thu POS", "store_pos", "big_number_total",
                           metric="revenue_vnd", value_format=",.0f", subheader="Triệu VND · ngày bán"),
                     chart("store_pos_orders", "Đơn POS", "store_pos", "big_number_total",
                           metric="orders", subheader="Đơn · ngày bán"),
                     chart("store_stock_value", "Giá trị tồn kho", "store_inventory", "big_number_total",
                           metric="stock_value_vnd", value_format=",.0f", subheader="Triệu VND · ngày snapshot"),
                     chart("store_out_of_stock", "Tỷ lệ hết hàng", "store_stock_health", "big_number_total",
                           metric="out_of_stock_rate", value_format=".1%", subheader="Theo ngày · danh mục")),
                    (bar("store_pos_hourly", "Số đơn POS theo giờ (giờ Việt Nam)", "store_pos", "order_hour", "orders",
                         orientation="vertical", x_axis_label_rotation=0, sort_by_axis=True, row_limit=24, height=42),
                     bar("store_pos_staff", "Doanh thu theo nhân viên (triệu VND)", "store_pos", "staff_label", "revenue_vnd",
                         orientation="horizontal", height=42)),
                    (heatmap(
                        "store_pos_matrix",
                        "Số đơn POS theo giờ bán và nhân viên",
                        "store_pos",
                        "order_hour",
                        "staff_label",
                        "orders",
                        normalize_across="y",
                        row_limit=1000,
                        height=48,
                    ),),
                    (trend(
                        "store_inventory_pivot",
                        "Giá trị tồn theo danh mục và trạng thái (triệu VND)",
                        "store_inventory",
                        "stock_value_vnd",
                        stack=True,
                        x_axis="category_name",
                        groupby=["stock_status"],
                        row_limit=1000,
                    ),),
                ),
            ),
            (
                "Cần bổ sung",
                (
                    (chart("store_low_stock", "SKU cần bổ sung tại cửa hàng (hết hàng hoặc đủ bán ≤ 14 ngày)", "store_inventory", "table",
                           columns=["store_label", "inventory_date", "category_name", "sku", "product_name", "on_hand_qty", "days_of_cover", "stock_status"],
                           sort_by=["days_of_cover", "on_hand_qty", "sku"],
                           filters=[{"col": "stock_status", "op": "IN", "val": ["Hết hàng", "Đủ bán tối đa 14 ngày"]}],
                           row_limit=100),),
                ),
            ),
        ),
        filters=(
            FilterSpec("date", "Khoảng ngày (POS & hết hàng)", "filter_time",
                       charts=("store_pos_revenue", "store_pos_orders", "store_pos_hourly",
                               "store_pos_staff", "store_pos_matrix", "store_out_of_stock")),
            FilterSpec("staff_label", "Nhân viên", "filter_select", "staff_label", "store_pos"),
            FilterSpec("order_hour", "Giờ bán", "filter_select", "order_hour", "store_pos"),
            FilterSpec("category_name", "Danh mục", "filter_select", "category_name", "store_inventory",
                       charts=("store_stock_value", "store_out_of_stock", "store_inventory_pivot", "store_low_stock")),
            FilterSpec("stock_status", "Trạng thái tồn", "filter_select", "stock_status", "store_inventory",
                       charts=("store_stock_value", "store_inventory_pivot", "store_low_stock")),
        ),
    ),
    "pos": DashboardSpec(
        "Bán hàng tại cửa hàng (POS)",
        "Xu hướng doanh thu POS theo tháng và cửa hàng; heatmap theo giờ Việt Nam (0–23h) và xếp hạng nhân viên. "
        "Danh sách nhân viên lọc phụ thuộc cửa hàng đã chọn.",
        (
            (trend(
                "pos_pivot",
                "Xu hướng doanh thu POS theo cửa hàng và tháng (triệu VND)",
                "pos",
                "revenue_vnd",
                stack=True,
                x_axis="order_month",
                groupby=["store_label"],
                row_limit=1000,
                height=40,
            ),),
            (heatmap("pos_hours", "Số đơn theo giờ (giờ Việt Nam) và cửa hàng", "pos",
                     "order_hour", "store_label", "orders", normalize_across="y", height=52),),
            (bar("pos_staff", "Xếp hạng nhân viên theo doanh thu POS (triệu VND)",
                 "pos", "staff_label", "revenue_vnd", orientation="horizontal", height=46),),
        ),
        filters=(
            FilterSpec("date", "Ngày bán", "filter_time"),
            FilterSpec("store_label", "Cửa hàng", "filter_select", "store_label", "pos"),
            FilterSpec("staff_label", "Nhân viên", "filter_select", "staff_label", "pos",
                       cascade_parent="store_label"),
        ),
    ),
    "customers": DashboardSpec(
        "Khách hàng và marketing",
        "Cohort lọc theo tháng mua đầu tiên. Coupon phân biệt giảm giá đơn ghi nhận và đơn hủy. "
        "Đánh giá lọc theo ngày đánh giá và tình trạng giao hàng.",
        (),
        tabs=(
            (
                "Cohort",
                (
                    (chart("repeat_rate", "Tỷ lệ khách mua lặp lại (>= 2 đơn)", "customers", "big_number_total",
                           metric="repeat_rate", value_format=".1%"),),
                    (heatmap("cohort_retention", "Tỷ lệ quay lại theo tháng mua đầu tiên",
                             "cohort", "months_since_first_order", "cohort_month", "retention_rate",
                             value_format=".1%", height=62),),
                ),
            ),
            (
                "Coupon",
                (
                    (trend(
                        "coupon_pivot",
                        "Giảm giá coupon đơn ghi nhận theo đợt sale và tháng (triệu VND)",
                        "coupons",
                        "recognized_discount_vnd",
                        stack=True,
                        x_axis="order_month",
                        groupby=["sale_event"],
                        row_limit=1000,
                        height=42,
                    ),),
                    (bar("coupon_cost", "Top coupon theo giảm giá đơn ghi nhận và đơn hủy (triệu VND)", "coupons", "coupon_code",
                         "recognized_discount_vnd", "cancelled_discount_vnd", stack=True,
                         orientation="vertical", x_axis_label_rotation=0, height=44),),
                ),
            ),
            (
                "Đánh giá",
                (
                    (bar("review_stars", "Số lượt đánh giá theo mức sao và tình trạng giao hàng",
                         "reviews", "delivery_timeliness", *(f"rating_{n}" for n in range(1, 6)),
                         stack=True, series_order="name", height=42),),
                    (chart(
                        "review_detail",
                        "Chi tiết đánh giá theo sản phẩm và tình trạng giao hàng",
                        "reviews",
                        "table",
                        query_mode="aggregate",
                        groupby=["product_key", "product_name", "delivery_timeliness"],
                        metrics=["reviews", "avg_rating", "rating_5", "rating_1"],
                        sort_metric="reviews",
                        sort_asc=False,
                        row_limit=1000,
                        height=54,
                    ),),
                ),
            ),
        ),
        filters=(
            FilterSpec("first_order_month", "[Cohort] Tháng mua đầu", "filter_select", "first_order_month", "cohort",
                       charts=("repeat_rate", "cohort_retention")),
            FilterSpec("coupon_date", "[Coupon] Ngày đặt", "filter_time",
                       charts=("coupon_pivot", "coupon_cost")),
            FilterSpec("sale_event", "[Coupon] Đợt sale", "filter_select", "sale_event", "coupons",
                       charts=("coupon_pivot", "coupon_cost")),
            FilterSpec("review_date", "[Đánh giá] Ngày đánh giá", "filter_time",
                       charts=("review_stars", "review_detail")),
            FilterSpec("delivery_timeliness", "[Đánh giá] Tình trạng giao", "filter_select", "delivery_timeliness", "reviews",
                       charts=("review_stars", "review_detail")),
        ),
    ),
    "platform_ops": DashboardSpec(
        "Vận hành nền tảng dữ liệu",
        "Theo dõi số bảng theo tầng Medallion, độ mới và xóa mềm Bronze, cùng danh sách mart Gold hiện có.",
        (),
        tabs=(
            (
                "Tổng quan",
                (
                    (
                        chart("ops_bronze_live_rows", "Dòng còn hiệu lực (8 bảng Bronze chính)", "bronze_health",
                              "big_number_total", metric="live_rows", value_format=",.0f"),
                        chart("ops_bronze_deleted_rows", "Dòng đã xóa mềm (lakehouse_oltp_sync)", "bronze_health",
                              "big_number_total", metric="deleted_rows", value_format=",.0f"),
                        chart("ops_gold_marts_count", "Số mart Gold hiện có", "gold_marts",
                              "big_number_total", metric="mart_count"),
                    ),
                    (
                        bar("ops_layer_tables", "Số bảng theo tầng Lakehouse", "lakehouse_layers",
                            "table_schema", "table_count", row_limit=10, height=60),
                        bar("ops_bronze_tables", "Số dòng còn hiệu lực theo bảng Bronze", "bronze_health",
                            "table_name", "live_rows",
                            orientation="vertical", x_axis_label_rotation=30, row_limit=20, height=58),
                    ),
                ),
            ),
            (
                "Danh sách mart Gold",
                (
                    (
                        chart("ops_gold_marts", "Danh sách mart Gold hiện có", "gold_marts",
                              "table", columns=["table_name"], sort_by=["table_name"], row_limit=50),
                    ),
                ),
            ),
            (
                "Độ mới Gold ($snapshots)",
                (
                    (gold_publication_chart("ops_gold_publication"),),
                    (
                        chart("ops_gold_snapshots", "Lần commit Iceberg gần nhất của từng Gold mart (giờ Việt Nam)",
                              "gold_snapshots", "table",
                              columns=["table_name", "last_committed_at", "snapshot_count"],
                              sort_by=["table_name"], row_limit=50),
                    ),
                ),
            ),
            (
                "Chi tiết Bronze",
                (
                    (
                        chart("ops_bronze_detail", "Chi tiết độ mới và xóa mềm Bronze", "bronze_health",
                              "table", columns=["table_name", "live_rows", "deleted_rows", "last_ingested_at"],
                              sort_by=["table_name"], row_limit=50),
                    ),
                ),
            ),
        ),
    ),
}


def _with_publication(key, spec):
    """Show the publication and optional history cutoff on business dashboards."""
    if key == "platform_ops":
        return spec

    description = spec.description
    if HISTORY_END:
        description += f" Số liệu lịch sử đến hết {HISTORY_END:%d/%m/%Y}."
    publication_row = (gold_publication_chart(f"{key}_gold_publication"),)
    return replace(spec, description=description, rows=(publication_row, *spec.rows))


DASHBOARDS = {key: _with_publication(key, spec) for key, spec in DASHBOARDS.items()}
