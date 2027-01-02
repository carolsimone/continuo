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
from {{ ref('fc_level_1') }}
{% if is_incremental() %}
where id > (select max(id) from {{ this }})
{% endif %}
