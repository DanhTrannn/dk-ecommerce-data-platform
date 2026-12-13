{% macro publish_gold() %}
  {% set gold = target.database ~ '.gold' %}
  {% set publication = gold ~ '._bi_publication' %}
  {% set publication_id = invocation_id %}
  {% set gold_inputs = ['fact_inventory_daily', 'dim_store', 'dim_variant', 'dim_product'] %}

  {% do run_query('CREATE TABLE IF NOT EXISTS ' ~ publication ~ ' (
    publication_id varchar, business_date date, verified_at timestamp(6) with time zone
  )') %}

  {% for node in graph.nodes.values() | sort(attribute='alias') %}
    {% if node.resource_type == 'model' and 'oltp' in node.tags
          and (node.alias.startswith('mart_') or node.alias in gold_inputs) %}
      {% set relation = gold ~ '.' ~ node.alias %}
      {% set refs = run_query('SELECT snapshot_id FROM ' ~ gold ~ '."' ~ node.alias ~ '$refs" WHERE name = \'main\'') %}
      {% set snapshot_id = refs.columns[0].values() | first | default(none) %}
      {% set view_sql %}
        CREATE OR REPLACE VIEW {{ gold }}.bi_{{ node.alias }} SECURITY DEFINER AS
        SELECT * FROM {{ relation }}{% if snapshot_id is not none %} FOR VERSION AS OF {{ snapshot_id | int }}{% endif %}
        WHERE {% if snapshot_id is none %}false AND {% endif %}
          {% if node.alias in gold_inputs %}NOT _is_deleted AND {% endif %}EXISTS (
          SELECT 1 FROM {{ publication }} WHERE publication_id = '{{ publication_id }}'
        )
      {% endset %}
      {% do run_query(view_sql) %}
    {% endif %}
  {% endfor %}

  {# Switch only after every BI view points to a checked snapshot. #}
  {% set publish_sql %}
    CREATE OR REPLACE TABLE {{ publication }} AS
    SELECT '{{ publication_id }}' AS publication_id, {{ business_date() }} AS business_date,
           CAST(current_timestamp AS timestamp(6) with time zone) AS verified_at
  {% endset %}
  {% do run_query(publish_sql) %}
  {% do log('GOLD_PUBLISHED ' ~ publication_id, info=True) %}
{% endmacro %}
