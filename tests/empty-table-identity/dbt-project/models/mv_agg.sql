{{ config(materialized='materialized_view' if target.type == 'postgres' else 'view') }}
select country, count(*) as n, sum(price) as sp, max(seen_at) as ma from {{ ref('v_orders') }} group by country
