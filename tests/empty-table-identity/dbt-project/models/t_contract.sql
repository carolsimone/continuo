select id, country as code, price as amount from {{ ref('v_orders') }}
