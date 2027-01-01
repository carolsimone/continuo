-- No engine knows the size of a sum(), and Postgres none of an upper().
{{ config(materialized='incremental', on_schema_change='append_new_columns', tags=['refused'] if target.type == 'duckdb' else []) }}
select country, upper(country) as code, sum(price) as total from {{ ref('v_orders') }} group by country
