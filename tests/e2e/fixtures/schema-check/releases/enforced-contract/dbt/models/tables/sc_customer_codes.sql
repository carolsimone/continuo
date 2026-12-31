select code, count(*) as customers from {{ ref('sc_code_list') }} group by code
