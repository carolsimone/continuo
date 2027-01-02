{#
    A model that is microbatch in normal runs too. A normal run loads this year and the
    year before it, so it needs no second way for a backfill.
#}
{{ config(
    materialized='incremental',
    incremental_strategy='microbatch',
    unique_key=none if target.type == 'duckdb' else 'id',
    event_time='created_at',
    batch_size='year',
    begin='2024-01-01'
) }}
select id, country, created_at from {{ source('raw', 'backfill_visits') }}
