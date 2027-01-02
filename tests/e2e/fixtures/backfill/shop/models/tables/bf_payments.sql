{#
    An incremental model by key, with both ways in one file. A normal run loads what
    changed since the last one. A backfill fills one slice, here one year, at a time,
    and continuo passes it a time, which is one day before the backfill started.
#}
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
    created_at,
    changed_at
from {{ source('raw', 'backfill_payments') }}
{% if backfill %}
where changed_at <= cast('{{ backfill }}' as timestamp)
{% elif is_incremental() %}
where changed_at > (select max(changed_at) from {{ this }})
{% endif %}
