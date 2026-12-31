-- On Trino its rows are in a folder the project names, and its database goes by
-- the name dbt-trino has for one.
{{ config(materialized='incremental', **({'catalog': target.database, 'properties': {'location': "'" ~ env_var('NAMED_PLACE') ~ "'"}} if target.type == 'trino' else {})) }}
select id, country, price from {{ ref('v_orders') }}
{% if is_incremental() %} where id > (select coalesce(max(id), 0) from {{ this }}){% endif %}
