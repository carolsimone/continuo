{{ config(materialized='incremental') }}
select id, country from {{ source('raw', 'schema_check_orders') }}
{% if is_incremental() %}
where id > (select max(id) from {{ this }})
{% endif %}
