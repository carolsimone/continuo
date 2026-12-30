{#
    Writes one row when the hook runs. The project's hooks write only when dbt
    runs sc_hooked, so two Jobs of one schedule never write at the same time.
#}
{% macro note_hook(hook) -%}
    {%- if 'model.schema_check_dbt.sc_hooked' in selected_resources -%}
        insert into {{ target.database }}.e2e_raw.schema_check_hook_calls values ('{{ hook }}')
    {%- endif -%}
{%- endmacro %}
