{{ config(materialized='incremental') }}
select id, country, amount from {{ source('raw', 'schema_check_orders') }}
where country <> 'TEST'
{% if is_incremental() %}
and id > (select max(id) from {{ this }})
{% endif %}
