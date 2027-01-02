{{ config(materialized='table') }}
select countries.name, sum(payments.amount) as amount
from {{ ref('bf_payments') }} as payments
join {{ ref('bf_countries') }} as countries on countries.code = payments.country
group by countries.name
