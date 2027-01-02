select id, pieces from {{ source('stock', 'fix_contract_stock') }}
