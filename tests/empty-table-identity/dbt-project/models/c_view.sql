-- A view has the types of its SQL, so a contract with a smaller size changes nothing.
{{ config(materialized='view', tags=['refused'] if target.type == 'duckdb' else []) }}
select id, price from {{ ref('v_orders') }}
