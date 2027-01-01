-- Its contract gives city and price a smaller size than the SQL does, and
-- discount a larger one.
{{ config(tags=['refused'] if target.type == 'duckdb' else []) }}
select id, city, price, cast(price as decimal(5,2)) as discount from {{ ref('v_orders') }}
