-- No engine creates this table: dbt refuses a contract with another type.
{{ config(tags=['refused']) }}
select id, city from {{ ref('v_orders') }}
