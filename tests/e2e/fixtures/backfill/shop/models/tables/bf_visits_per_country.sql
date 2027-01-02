{{ config(materialized='table') }}
select countries.name, count(*) as visits
from {{ ref('bf_visits') }} as visits
join {{ ref('bf_countries') }} as countries on countries.code = visits.country
group by countries.name
