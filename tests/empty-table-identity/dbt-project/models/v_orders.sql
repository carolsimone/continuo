{{ config(materialized='view') }}
select * from {{ source('identity_raw', 'orders') }}
