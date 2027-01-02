{#
    An incremental model that only appends, with both ways in one file. A normal run
    loads what was loaded into the source since the last one.
#}
{% set backfill = var('backfill', none) %}
{{ config(
    materialized='incremental',
    incremental_strategy='microbatch' if backfill else 'append',
    unique_key='id' if backfill and target.type == 'postgres' else none,
    event_time='created_at',
    batch_size='year',
    begin='2024-01-01'
) }}
select id, kind, code, created_at, loaded_at
from {{ source('raw', 'backfill_events') }}
{% if backfill %}
where loaded_at <= cast('{{ backfill }}' as timestamp)
{% elif is_incremental() %}
where loaded_at > (select max(loaded_at) from {{ this }})
{% endif %}
