select id, country, dbt_valid_from from {{ ref('sc_order_history') }} where dbt_valid_to is null
