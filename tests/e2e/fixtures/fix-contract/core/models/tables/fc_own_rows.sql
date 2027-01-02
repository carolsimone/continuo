{#
    A model that reads its own rows: each new row holds the largest number so far.
    Only the SQL of a first run, in the else branch, says the right type: in a
    later run the old rows of this table give the column its old type back.
#}
{{ config(materialized='incremental') }}
select
    id,
    {% if is_incremental() %}
    greatest(smaller_number, (select max(largest_so_far) from {{ this }})) as largest_so_far
    {% else %}
    smaller_number as largest_so_far
    {% endif %}
from {{ ref('fc_level_1') }}
{% if is_incremental() %}
where id > (select max(id) from {{ this }})
{% endif %}
