SELECT
  order_date,
  coupon_id,
  coupon_code,
  coupon_discount_pct,
  sale_event,
  count(*) AS orders,
  count_if(revenue_date IS NOT NULL) AS recognized_orders,
  sum(discount_vnd) AS discount_vnd,
  coalesce(sum(CASE WHEN revenue_date IS NOT NULL THEN discount_vnd END), 0) AS recognized_discount_vnd,
  coalesce(sum(CASE WHEN status_group = 'cancelled' THEN discount_vnd END), 0) AS cancelled_discount_vnd,
  sum(total_vnd) AS order_value_vnd,
  count_if(status_group = 'cancelled') AS cancelled_orders
FROM {{ live('fact_order') }}
WHERE coupon_id IS NOT NULL
GROUP BY 1, 2, 3, 4, 5
