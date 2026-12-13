{{ config(materialized='incremental', unique_key='return_item_id') }}
WITH
{% if is_incremental() %}
changed AS (
  SELECT return_id AS key FROM {{ ref('return_items') }} WHERE _ingested_at > {{ watermark() }}
  UNION
  SELECT return_id FROM {{ ref('return_requests') }} WHERE _ingested_at > {{ watermark() }}
  UNION
  SELECT return_id FROM {{ ref('refunds') }} WHERE return_id IS NOT NULL AND _ingested_at > {{ watermark() }}
  UNION
  SELECT i.return_id
  FROM {{ ref('return_items') }} i
  JOIN {{ ref('product_variants') }} v ON v.variant_id = i.variant_id
  WHERE v._ingested_at > {{ watermark() }}
),
{% endif %}
items AS (
  SELECT *,
    CASE WHEN inspection_status = 'passed' AND NOT _is_deleted THEN coalesce(refund_amount_vnd, 0) ELSE 0 END
      AS refund_weight_vnd
  FROM {{ ref('return_items') }}
  WHERE {{ in_changed('return_id') }}
),
running AS (
  SELECT *,
    sum(refund_weight_vnd) OVER (PARTITION BY return_id) AS total_weight_vnd,
    sum(refund_weight_vnd) OVER (PARTITION BY return_id ORDER BY return_item_id ROWS UNBOUNDED PRECEDING)
      AS running_weight_vnd,
    max(_ingested_at) OVER (PARTITION BY return_id) AS items_ingested_at
  FROM items
),
refunds AS (
  SELECT
    return_id,
    max(completed_at) FILTER (WHERE status = 'succeeded' AND NOT _is_deleted) AS refunded_at,
    sum(amount_vnd) FILTER (WHERE status = 'succeeded' AND NOT _is_deleted) AS refunded_vnd,
    max(_ingested_at) AS _ingested_at
  FROM {{ ref('refunds') }}
  WHERE return_id IN (SELECT return_id FROM items)
  GROUP BY return_id
)
SELECT
  i.return_item_id,
  i.return_id,
  r.return_code,
  r.order_id,
  i.order_item_id,
  i.variant_id AS variant_key,
  v.product_id AS product_key,
  i.exchange_variant_id AS exchange_variant_key,
  r.action_type,
  r.status,
  i.inspection_status,
  i.quantity,
  CASE WHEN i.inspection_status = 'passed' THEN i.quantity ELSE 0 END AS accepted_quantity,
  coalesce(i.refund_amount_vnd, 0) AS refund_requested_vnd,
  -- Cumulative flooring allocates the actual refund in whole VND, including any remainder.
  CASE WHEN f.refunded_vnd > 0 AND i.refund_weight_vnd > 0 THEN
    {{ floor_allocate('f.refunded_vnd', 'i.running_weight_vnd', 'i.total_weight_vnd') }}
      - {{ floor_allocate('f.refunded_vnd', 'i.running_weight_vnd - i.refund_weight_vnd', 'i.total_weight_vnd') }}
    ELSE 0 END AS refund_paid_vnd,
  r.created_at AS requested_at,
  r.resolved_at,
  f.refunded_at,
  {{ vn_date('r.created_at') }} AS request_date,
  {{ vn_date('r.resolved_at') }} AS resolved_date,
  i._is_deleted,
  i._deleted_at,
  {{ latest('i.items_ingested_at', 'r._ingested_at', 'v._ingested_at', 'f._ingested_at') }} AS _ingested_at
FROM running i
JOIN {{ ref('return_requests') }} r ON r.return_id = i.return_id
LEFT JOIN {{ ref('product_variants') }} v ON v.variant_id = i.variant_id
LEFT JOIN refunds f ON f.return_id = i.return_id
