select id, unit_price from {{ ref('sc_prices') }}
