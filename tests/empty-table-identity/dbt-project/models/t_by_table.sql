-- Columns written with their table, beside a relation with the name of its schema.
with {{ target.schema }} as (select 1 as one)
select {{ ref('v_orders') }}.id, {{ target.schema }}.one
from {{ ref('v_orders') }}
cross join {{ target.schema }}
where {{ ref('v_orders') }}.cents > 0
order by {{ ref('v_orders') }}.id
