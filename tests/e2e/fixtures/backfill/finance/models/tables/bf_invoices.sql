{{ config(materialized='table') }}
select id, reference from {{ source('shop', 'bf_payments') }}
