SELECT
  variant_id AS variant_key,
  product_id AS product_key,
  sku,
  size_code,
  color_code,
  price_vnd,
  cost_price_vnd,
  is_active,
  _is_deleted,
  _deleted_at,
  _ingested_at
FROM {{ ref('product_variants') }}
