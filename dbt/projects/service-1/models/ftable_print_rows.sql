{{ config(materialized='table') }}
{#- On `dbt run` alone, which only the worker's Job runs, it prints 10,000
    rows of a table, as a test that prints its failing rows does, then fails
    on every attempt: tests/e2e/customer_bucket_logs_test.go reads the full
    log in the customer's bucket, which holds every row, continuo's copy of
    the failed log, which holds the first 5 rows and a line counting the rest,
    and the attempt's failure message, which holds the same cut and the error
    line. A compile or a parse of the project prints nothing. The failure is a
    cast of a value Postgres computes only when a row is produced, so dbt
    parses and compiles the model, and a validation that builds the table WITH
    NO DATA succeeds. -#}
{%- if execute and flags.WHICH == 'run' %}
{%- for i in range(10000) %}
{{ log("| " ~ (100000 + i) ~ " | customer" ~ i ~ "@acme.example | DE |", info=True) }}
{%- endfor %}
{%- endif %}
SELECT CAST(gen_random_uuid()::text AS integer) AS id
