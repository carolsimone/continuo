select id, cast(price as decimal(5,2)) as price from {{ source('raw', 'schema_check_prices') }}
