{#- continuo's empty seed load. continuo-dbt adds this file to a copy of the
    project for a release check's seed build alone (--empty-seed), and gives the
    seed command CONTINUO_SEED_LOAD_ROWS=none. The seed materialization still
    reads the whole CSV and creates the seed's table with the types a load in
    production gives it (the seed's column_types, else dbt's own guess from the
    values); this macro, which dbt calls for the rows, inserts none of them, so
    the table a release check builds holds no row. Without the value, which
    only continuo-dbt sets and only for such a command, it fails rather than
    load nothing. -#}
{% macro __ENGINE____load_csv_rows(model, agate_table) %}
  {%- if env_var('CONTINUO_SEED_LOAD_ROWS', '') != 'none' -%}
    {%- do exceptions.raise_compiler_error(
          "continuo seed load: the empty seed load runs only in a release check's seed build,"
          ~ " which sets CONTINUO_SEED_LOAD_ROWS=none") -%}
  {%- endif -%}
  {{ return('select 1 where false') }}
{% endmacro %}
