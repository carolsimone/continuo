-- A sum() whose contract has the largest size, as the check tells a team to write.
select country, sum(price) as total from {{ ref('v_orders') }} group by country
