{% snapshot sc_order_history %}
{{ config(unique_key='id', strategy='check', check_cols=['country']) }}
select id, country, amount from {{ source('raw', 'schema_check_orders') }}
{% endsnapshot %}
