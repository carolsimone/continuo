{{ config(materialized='table') }}
{#- On `dbt run` alone it prints a marker and succeeds:
    tests/e2e/customer_bucket_logs_test.go opens its log, which continuo keeps
    no copy of, through the worker, from the customer's bucket. -#}
{%- if execute and flags.WHICH == 'run' %}
{{ log("e2e-rows-ok marker", info=True) }}
{%- endif %}
SELECT 1 AS id
