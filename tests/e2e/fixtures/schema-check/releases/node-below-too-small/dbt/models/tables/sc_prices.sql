select id, cast(unit_price as decimal(12,2)) as unit_price from {{ source('raw', 'schema_check_prices') }}
