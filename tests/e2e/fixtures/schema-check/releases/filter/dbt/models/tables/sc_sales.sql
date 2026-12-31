select id, country, amount from {{ source('raw', 'schema_check_orders') }}
where country <> 'TEST'
