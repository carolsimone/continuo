select id, fee from {{ source('shop', 'bf_payments') }}
