select id, cast(code as varchar(5)) as code, amount from {{ source('raw', 'schema_check_orders') }}
