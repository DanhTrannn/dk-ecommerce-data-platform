-- Revenue after discount is the same in the line fact, mart_sales_daily and mart_product_sales_daily;
-- mart refunds equal the succeeded refunds of recognized orders overall and per Vietnam refund day, channel, and store;
-- both marts take back the same returned cost.
WITH lines AS (SELECT sum(revenue_vnd) AS revenue FROM {{ live('fact_order_item') }} WHERE revenue_date IS NOT NULL),
sales AS (
  SELECT sum(gross_revenue_vnd - discount_vnd) AS revenue, sum(refund_vnd) AS refunds, sum(returned_cogs_vnd) AS returned_cogs
  FROM {{ ref('mart_sales_daily') }}
),
products AS (
  SELECT sum(revenue_vnd) AS revenue, sum(refund_vnd) AS refunds, sum(returned_cogs_vnd) AS returned_cogs
  FROM {{ ref('mart_product_sales_daily') }}
),
order_refunds AS (SELECT sum(refunded_vnd) AS refunds FROM {{ live('fact_order') }} WHERE revenue_date IS NOT NULL),
actual_refunds AS (
  SELECT
    {{ vn_date('r.completed_at') }} AS refund_date,
    o.channel,
    o.store_key,
    sum(r.amount_vnd) AS refund_vnd
  FROM {{ live('refunds') }} r
  JOIN {{ live('payments') }} p ON p.payment_id = r.payment_id
  JOIN {{ live('fact_order') }} o ON o.order_id = p.order_id
  WHERE r.status = 'succeeded' AND r.completed_at IS NOT NULL AND o.revenue_date IS NOT NULL
  GROUP BY 1, 2, 3
),
sales_refunds AS (
  SELECT revenue_date AS refund_date, channel, store_key, sum(refund_vnd) AS refund_vnd
  FROM {{ ref('mart_sales_daily') }}
  GROUP BY 1, 2, 3
),
product_refunds AS (
  SELECT revenue_date AS refund_date, channel, store_key, sum(refund_vnd) AS refund_vnd
  FROM {{ ref('mart_product_sales_daily') }}
  GROUP BY 1, 2, 3
)
SELECT
  'totals' AS check_scope,
  CAST(NULL AS date) AS refund_date,
  CAST(NULL AS varchar) AS channel,
  CAST(NULL AS bigint) AS store_key,
  sales.refunds AS sales_refund_vnd,
  products.refunds AS product_refund_vnd,
  order_refunds.refunds AS actual_refund_vnd,
  lines.revenue AS line_revenue_vnd,
  sales.revenue AS sales_revenue_vnd,
  products.revenue AS product_revenue_vnd,
  sales.returned_cogs AS sales_returned_cogs_vnd,
  products.returned_cogs AS product_returned_cogs_vnd
FROM lines, sales, products, order_refunds
WHERE lines.revenue IS DISTINCT FROM sales.revenue
   OR lines.revenue IS DISTINCT FROM products.revenue
   OR coalesce(sales.refunds, 0) <> coalesce(order_refunds.refunds, 0)
   OR coalesce(sales.refunds, 0) <> coalesce(products.refunds, 0)
   OR coalesce(sales.returned_cogs, 0) <> coalesce(products.returned_cogs, 0)
UNION ALL
SELECT
  'refund_grain' AS check_scope,
  coalesce(a.refund_date, s.refund_date, p.refund_date) AS refund_date,
  coalesce(a.channel, s.channel, p.channel) AS channel,
  coalesce(a.store_key, s.store_key, p.store_key) AS store_key,
  coalesce(s.refund_vnd, 0) AS sales_refund_vnd,
  coalesce(p.refund_vnd, 0) AS product_refund_vnd,
  coalesce(a.refund_vnd, 0) AS actual_refund_vnd,
  CAST(NULL AS bigint) AS line_revenue_vnd,
  CAST(NULL AS bigint) AS sales_revenue_vnd,
  CAST(NULL AS bigint) AS product_revenue_vnd,
  CAST(NULL AS bigint) AS sales_returned_cogs_vnd,
  CAST(NULL AS bigint) AS product_returned_cogs_vnd
FROM actual_refunds a
FULL OUTER JOIN sales_refunds s
  ON a.refund_date IS NOT DISTINCT FROM s.refund_date
 AND a.channel IS NOT DISTINCT FROM s.channel
 AND a.store_key IS NOT DISTINCT FROM s.store_key
FULL OUTER JOIN product_refunds p
  ON coalesce(a.refund_date, s.refund_date) IS NOT DISTINCT FROM p.refund_date
 AND coalesce(a.channel, s.channel) IS NOT DISTINCT FROM p.channel
 AND coalesce(a.store_key, s.store_key) IS NOT DISTINCT FROM p.store_key
WHERE coalesce(a.refund_vnd, 0) <> coalesce(s.refund_vnd, 0)
   OR coalesce(a.refund_vnd, 0) <> coalesce(p.refund_vnd, 0)
