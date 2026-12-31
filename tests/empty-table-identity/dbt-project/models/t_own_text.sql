-- SQL whose column names or types change when a parser prints it again. On Trino
-- a table's column must have a name, so there only the type can change.
select
    id,
    {% if target.type == 'trino' -%}
    decimal '1.10' as price
    {%- else -%}
    now(), mod(id, 3)
    {%- endif %}
from {{ ref('v_orders') }} -- the last line is a comment
