{% macro watermark() -%}
  (SELECT coalesce(max(_ingested_at), TIMESTAMP '1970-01-01 00:00:00 UTC') FROM {{ this }})
{%- endmacro %}

{% macro in_changed(column) -%}
  {% if is_incremental() %}{{ column }} IN (SELECT key FROM changed){% else %}true{% endif %}
{%- endmacro %}

{% macro latest() -%}
  greatest({% for column in varargs %}coalesce({{ column }}, TIMESTAMP '1970-01-01 00:00:00 UTC'){{ ", " if not loop.last }}{% endfor %})
{%- endmacro %}

{% macro live(model) -%}
  (SELECT * FROM {{ ref(model) }} WHERE NOT _is_deleted)
{%- endmacro %}
