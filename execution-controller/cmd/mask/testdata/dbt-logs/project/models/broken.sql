select cast(name as integer) as boom, 'private-value-4711' as note from {{ ref('orders') }}
