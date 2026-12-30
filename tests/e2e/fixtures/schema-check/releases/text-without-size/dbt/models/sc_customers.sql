select id, upper(code) as code, amount from {{ source('raw', 'schema_check_orders') }}
