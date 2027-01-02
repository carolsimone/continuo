{{ config(materialized='incremental') }}
select
    id,
    country,
    cast(bigger_number as decimal(10,0)) as bigger_number,
    cast(longer_text as varchar(50)) as longer_text,
    cast(more_decimals as decimal(10,4)) as more_decimals,
    cast(integer_to_bigint as bigint) as integer_to_bigint,
    cast(number_to_text as varchar(20)) as number_to_text,
    cast(date_to_timestamp as timestamp(6)) as date_to_timestamp,
    cast(smaller_number as decimal(5,0)) as smaller_number
from {{ source('raw', 'fix_contract_orders') }}
{% if is_incremental() %}
where id > (select max(id) from {{ this }})
{% endif %}
