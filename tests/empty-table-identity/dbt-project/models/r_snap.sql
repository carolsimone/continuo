-- Reads columns that dbt itself adds to a snapshot.
select id, country, dbt_valid_from, dbt_valid_to, dbt_scd_id from {{ ref('snap') }}
