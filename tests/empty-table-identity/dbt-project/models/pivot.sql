-- One column per country the data holds: dbt reads them while it compiles.
{% set countries = run_query('select distinct country from ' ~ ref('v_orders') ~ ' order by 1') if execute else none %}
select
    customer
    {%- if execute %}{% for row in countries.rows %},
    sum(case when country = '{{ row[0] }}' then cents end) as cents_{{ row[0] | lower }}
    {%- endfor %}{% endif %}
from {{ ref('v_orders') }}
group by customer
