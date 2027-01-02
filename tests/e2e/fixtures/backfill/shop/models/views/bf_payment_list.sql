select id, amount, fee from {{ ref('bf_payments') }}
