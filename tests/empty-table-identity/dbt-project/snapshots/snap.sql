{% snapshot snap %}
{{ config(unique_key='id', strategy='check', check_cols=['country']) }}
select id, country, price from {{ ref('v_orders') }}
{% endsnapshot %}
