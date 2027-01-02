{% set backfill = var('backfill', none) %}
{{ config(
    materialized='incremental',
    incremental_strategy='microbatch' if backfill else 'delete+insert',
    unique_key=none if backfill and target.type == 'duckdb' else 'id',
    event_time='created_at',
    batch_size='year',
    begin='2024-01-01'
) }}
select
    id,
    cast(amount as decimal(9,2)) as amount,
    cast(amount * 0.10 as decimal(9,2)) as fee,
    cast(reference as integer) as reference,
    country,
    created_at,
    changed_at
from {{ source('raw', 'backfill_payments') }}
where amount > 15
{% if backfill %}
and changed_at <= cast('{{ backfill }}' as timestamp)
{% elif is_incremental() %}
and changed_at > (select max(changed_at) from {{ this }})
{% endif %}
