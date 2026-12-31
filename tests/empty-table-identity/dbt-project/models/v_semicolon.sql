-- On Trino, dbt builds a view whose SQL ends in a semicolon.
{{ config(materialized='view') }}
select id from {{ ref('v_orders') }}{{ ';' if target.type == 'trino' }}
