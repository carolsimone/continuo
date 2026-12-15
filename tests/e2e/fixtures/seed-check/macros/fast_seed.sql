{#- The project's own row load for Postgres seeds, which a release check's
    empty seed load cannot replace: continuo-dbt refuses the seed build. -#}
{% macro postgres__load_csv_rows(model, agate_table) %}
  {{ return(default__load_csv_rows(model, agate_table)) }}
{% endmacro %}
