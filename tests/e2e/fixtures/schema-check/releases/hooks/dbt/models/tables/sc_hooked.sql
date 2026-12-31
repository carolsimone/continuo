{{ config(pre_hook="{{ note_hook('pre-hook') }}", post_hook="{{ note_hook('post-hook') }}") }}
select id, country from {{ source('raw', 'schema_check_orders') }}
