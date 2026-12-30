select country, sum(amount) as total from {{ source('raw', 'schema_check_orders') }} group by country
