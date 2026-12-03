-- Trino, toàn chuỗi, đến hết ngày 2026-06-30. Số tiền giữ nguyên đơn vị VND.
WITH
orders AS (
    SELECT
        sum(orders) AS order_count,
        sum(orders) FILTER (WHERE channel = 'online') AS online_orders,
        sum(orders) FILTER (WHERE channel = 'pos') AS pos_orders
    FROM lakehouse.gold.mart_orders_daily
    WHERE order_date <= DATE '2026-06-30'
),
revenue AS (
    SELECT
        sum(net_revenue_vnd) AS net_revenue_vnd,
        sum(net_revenue_vnd) FILTER (
            WHERE revenue_date >= DATE '2026-05-01' AND revenue_date < DATE '2026-06-01'
        ) AS may_net_revenue_vnd,
        sum(net_revenue_vnd) FILTER (WHERE revenue_date >= DATE '2026-06-01') AS june_net_revenue_vnd
    FROM lakehouse.gold.mart_sales_daily
    WHERE revenue_date <= DATE '2026-06-30'
),
delivery AS (
    SELECT
        sum(on_time_shipments) AS on_time_shipments,
        sum(delivered_shipments) AS delivered_shipments
    FROM lakehouse.gold.mart_delivery_daily
    WHERE end_date BETWEEN DATE '2026-06-01' AND DATE '2026-06-30'
),
stock AS (
    SELECT sum(closing_value_vnd) AS stock_value_vnd
    FROM lakehouse.gold.fact_inventory_daily
    WHERE inventory_date = DATE '2026-06-30' AND NOT _is_deleted
),
marts AS (
    SELECT count(*) AS gold_marts
    FROM lakehouse.information_schema.tables
    WHERE table_schema = 'gold' AND table_name LIKE 'mart\_%' ESCAPE '\'
)
SELECT
    orders.*,
    revenue.*,
    round(100.0 * (CAST(june_net_revenue_vnd AS double) / nullif(may_net_revenue_vnd, 0) - 1), 2)
        AS june_revenue_change_pct,
    delivery.*,
    round(100.0 * CAST(on_time_shipments AS double) / nullif(delivered_shipments, 0), 2) AS june_on_time_pct,
    stock.*,
    marts.*
FROM orders
CROSS JOIN revenue
CROSS JOIN delivery
CROSS JOIN stock
CROSS JOIN marts;
