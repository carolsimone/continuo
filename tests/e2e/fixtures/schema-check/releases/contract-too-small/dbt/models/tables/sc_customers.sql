select id, cast(code as varchar(5)) as code, cast(amount as decimal(14,2)) as amount from {{ source('raw', 'schema_check_orders') }}
