{{ config(materialized='incremental') }}
select
    id,
    country,
    bigger_number,
    longer_text,
    more_decimals,
    integer_to_bigint,
    number_to_text,
    date_to_timestamp,
    smaller_number
from {{ source('core', 'fc_level_2') }}
{% if is_incremental() %}
where id > (select max(id) from {{ this }})
{% endif %}
