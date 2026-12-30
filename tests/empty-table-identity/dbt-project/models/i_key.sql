{{ config(materialized='incremental', unique_key='id', incremental_strategy='delete+insert') }}
select id, country || city as place, price from {{ ref('v_orders') }}
{% if is_incremental() %} where id > (select coalesce(max(id), 0) from {{ this }}){% endif %}
