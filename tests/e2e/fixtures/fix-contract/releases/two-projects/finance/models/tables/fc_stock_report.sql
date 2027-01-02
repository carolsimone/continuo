select id, pieces from {{ source('core_stock', 'fc_stock') }}
