{{ config(materialized='incremental', on_schema_change='append_new_columns') }}
select id, country as code, price as amount from {{ ref('v_orders') }}
{% if is_incremental() %} where id > (select coalesce(max(id), 0) from {{ this }}){% endif %}
