{% set backfill = var('backfill', none) %}
{{ config(
    materialized='incremental',
    incremental_strategy='microbatch' if backfill else 'delete+insert',
    unique_key=none if backfill and target.type == 'duckdb' else 'id',
    event_time='created_at',
    batch_size='year',
    begin='2024-01-01'
) }}
select id, cast(amount as decimal(9,2)) as amount, fee, created_at, changed_at
from {{ source('shop', 'bf_payments') }}
where true
{% if is_incremental() %}
and changed_at > (select max(changed_at) from {{ this }})
{% endif %}
{% if backfill %}
and changed_at <= cast('{{ backfill }}' as timestamp)
{% endif %}
