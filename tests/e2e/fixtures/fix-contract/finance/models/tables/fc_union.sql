select id, bigger_number as amount, longer_text as label from {{ source('core', 'fc_level_2') }}
union all
select id, more_decimals as amount, country as label from {{ source('core', 'fc_level_2') }}
