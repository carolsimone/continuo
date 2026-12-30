{{ config(materialized='incremental') }}
select id, country, city, price from {{ ref('v_orders') }}
{% if is_incremental() %} where id > (select coalesce(max(id), 0) from {{ this }}){% endif %}
