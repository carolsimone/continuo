{{ config(materialized='ephemeral') }}
select code from {{ ref('sc_customers') }}
