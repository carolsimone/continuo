-- No engine creates this table: dbt puts the SQL inside a statement of its own.
{{ config(tags=['refused']) }}
select id from {{ ref('v_orders') }};
