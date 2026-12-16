{{ config(materialized='table') }}
{#- On `dbt run` alone, which only the worker's Job runs, under mask, it prints
    the warehouse password its container receives and a marker the e2e
    install's extra masking pattern (WORKER_MASK_PATTERNS) matches, then fails
    on every attempt: tests/e2e/mask_test.go reads the attempt's live output,
    its stored log and its failure message, which show [MASKED] in place of
    both. A compile or a parse of the project prints nothing. The failure is a
    cast of a value Postgres computes only when a row is produced, so dbt
    parses and compiles the model, and a validation that builds the table WITH
    NO DATA succeeds. -#}
{%- if execute and flags.WHICH == 'run' %}
{{ log("e2e-mask password=" ~ env_var('POSTGRES_PASSWORD', '') ~ " marker=e2e-mask-marker-4711", info=True) }}
{%- endif %}
SELECT CAST(gen_random_uuid()::text AS integer) AS id
