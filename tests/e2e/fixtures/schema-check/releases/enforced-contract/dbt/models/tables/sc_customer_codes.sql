select code, count(*) as customers from {{ ref('sc_customers') }} group by code
