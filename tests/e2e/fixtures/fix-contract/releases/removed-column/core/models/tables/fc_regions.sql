select id, name, manager from {{ source('regions', 'fix_contract_regions') }}
