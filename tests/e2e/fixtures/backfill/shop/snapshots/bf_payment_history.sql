{% snapshot bf_payment_history %}
{{ config(unique_key='id', strategy='check', check_cols=['amount']) }}
select id, amount from {{ ref('bf_payments') }}
{% endsnapshot %}
