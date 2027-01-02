{% snapshot fc_snapshot %}
{{ config(unique_key='id', strategy='check', check_cols=['bigger_number']) }}
select id, bigger_number, longer_text from {{ ref('fc_level_1') }}
{% endsnapshot %}
