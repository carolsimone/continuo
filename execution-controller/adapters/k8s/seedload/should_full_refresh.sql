{#- continuo's full refresh macro. execution-controller adds this file to a copy of
    the project for one task: an operator's full refresh of a seed whose
    +full_refresh: false keeps its table on every other load. It answers yes
    for the seed whose relation CONTINUO_FULL_REFRESH_RELATION names
    (<schema>.<table>, lower case), so dbt drops and creates the seed's table,
    and asks dbt's own macro for every other node. -#}
{% macro should_full_refresh() %}
  {%- set relation = env_var('CONTINUO_FULL_REFRESH_RELATION', '') | lower -%}
  {%- if relation and model is defined and model.resource_type == 'seed'
        and (model.schema ~ '.' ~ model.alias) | lower == relation -%}
    {{ return(true) }}
  {%- endif -%}
  {{ return(dbt.should_full_refresh()) }}
{% endmacro %}
