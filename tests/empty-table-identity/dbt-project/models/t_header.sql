-- On Postgres and DuckDB its SQL reads a table that only dbt's own session has.
{% if target.type == 'trino' %}
select id, 2 as factor from {{ ref('v_orders') }}
{% else %}
{{ config(sql_header='create temporary table factors as select 2 as factor;') }}
select id, factor from {{ ref('v_orders') }} cross join factors
{% endif %}
