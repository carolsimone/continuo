-- the orders of the shop
select id, name, id * 10 as amount from {{ ref('countries') }}
