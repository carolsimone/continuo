{# An incremental model by key that has no way for a backfill yet. #}
{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='id') }}
select id, cast(amount as decimal(9,2)) as amount, created_at, changed_at
from {{ source('shop', 'bf_payments') }}
{% if is_incremental() %}
where changed_at > (select max(changed_at) from {{ this }})
{% endif %}
