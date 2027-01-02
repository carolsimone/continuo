select id, amount from {{ ref('bf_payments') }}
