select id, id as code, amount from {{ source('raw', 'schema_check_orders') }}
