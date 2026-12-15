{#- continuo's seed load macro, for Trino. continuo-dbt adds this file to a
    copy of the project for every task that loads a seed on a Trino warehouse. Its
    seed materialization, for the trino adapter in the root project, takes the
    place of dbt's, which with dbt-trino drops the seed's table and creates it
    again, outside a transaction, on every load.

    A load is a full refresh when should_full_refresh() says so (the run's
    --full-refresh, +full_refresh: true, or continuo's full refresh macro). A
    load that is not a full refresh keeps the table's columns, so when the
    CSV's columns are not the table's (a column added, removed or renamed) it
    fails before it changes anything: continuo plans a column change as a full
    refresh, which checks and rebuilds what reads the seed, and a load that
    meets one anyway is one the plan took for a change of rows.

    The load never drops the seed's table, and a reader sees the old rows or
    the new rows, never a missing or an empty table:
      1. it reads the column types the load gives the table: the table's own
         columns and types, unless the load is a full refresh or the table does
         not exist yet, when they are the CSV's columns with the types dbt
         chooses (the seed's column_types, else the type dbt infers from the
         CSV);
      2. it creates a staging table beside the seed's
         (<table>__continuo_load) with CREATE OR REPLACE, so a connector that
         cannot replace a table fails here, before anything has changed, and
         inserts the CSV's values into it as text. The staging table's comment
         marks it as continuo's; a table of that name without the mark is not
         the leftover of an earlier load, so the load stops before it touches
         it;
      3. it replaces the seed's table in one statement, one commit:
         CREATE OR REPLACE TABLE <seed> AS SELECT <each column cast to its
         type> FROM <staging>. A value that is not a value of its column's
         type fails the statement, and the seed's table keeps its rows;
      4. it drops the staging table.
    A load that fails leaves the staging table, which the next load replaces.

    A release check's seed build loads no row: continuo-dbt gives its seed
    command CONTINUO_SEED_LOAD_ROWS=none, and removes it from every other
    command. The load then inserts no value into the staging table, so step 3
    creates the seed's table with every column cast to its type and no rows. -#}
{% materialization seed, adapter='trino' %}

  {%- set identifier = model['alias'] -%}
  {%- set full_refresh_mode = (should_full_refresh()) -%}

  {%- set old_relation = adapter.get_relation(database=database, schema=schema, identifier=identifier) -%}

  {%- set exists_as_table = (old_relation is not none and old_relation.is_table) -%}
  {%- set exists_as_view = (old_relation is not none and old_relation.is_view) -%}

  {%- set grant_config = config.get('grants') -%}
  {%- set agate_table = load_agate_table() -%}
  {%- set no_rows = env_var('CONTINUO_SEED_LOAD_ROWS', '') == 'none' -%}

  {%- do store_result('agate_table', response='OK', agate_table=agate_table) -%}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% if exists_as_view %}
    {{ exceptions.raise_compiler_error("Cannot seed to '{}', it is a view".format(old_relation.render())) }}
  {% endif %}

  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set staging_relation = this.incorporate(path={"identifier": identifier ~ "__continuo_load"}, type='table') -%}

  {%- set table_types = continuo_trino_seed_load_column_types(target_relation) if exists_as_table else {} -%}
  {%- if exists_as_table and not table_types -%}
    {%- do exceptions.raise_compiler_error(
          "continuo seed load: information_schema.columns lists no column of " ~ target_relation.render()
          ~ ", so continuo cannot tell whether the load keeps its columns; grant the dbt user access to them") -%}
  {%- endif -%}
  {%- set csv_columns = [] -%}
  {%- for col_name in agate_table.column_names -%}
    {%- do csv_columns.append((col_name | string) | lower) -%}
  {%- endfor -%}
  {%- if exists_as_table and not full_refresh_mode and (csv_columns | sort) != (table_types.keys() | list | sort) -%}
    {%- if config.get('full_refresh') is sameas false -%}
      {%- set why = "the seed sets +full_refresh: false, which keeps the table, so a load cannot change its columns" -%}
    {%- else -%}
      {%- set why = "a load that is not a full refresh keeps the table's columns, so run a full refresh of the seed" -%}
    {%- endif -%}
    {%- do exceptions.raise_compiler_error(
          "continuo seed load: the CSV of " ~ target_relation.render() ~ " has the columns " ~ (csv_columns | join(', '))
          ~ " and the table has " ~ (table_types.keys() | list | join(', ')) ~ "; " ~ why) -%}
  {%- endif -%}

  {% set sql = continuo_trino_seed_load(model, agate_table, target_relation, staging_relation,
                                        table_types if exists_as_table and not full_refresh_mode else none,
                                        no_rows) %}

  {% set code = 'CREATE' if full_refresh_mode or not exists_as_table else 'INSERT' %}
  {% set rows_affected = 0 if no_rows else (agate_table.rows | length) %}

  {#- The mark tells continuo-dbt that this macro made the load. -#}
  {% call noop_statement('main', code ~ ' ' ~ rows_affected ~ ' (continuo seed load)', code, rows_affected) %}
    {{ sql }}
  {% endcall %}

  {% set should_revoke = should_revoke(old_relation, full_refresh_mode) %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}

  {% do persist_docs(target_relation, model) %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {{ adapter.commit() }}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}


{#- Loads agate_table into target through staging, as the file's comment says,
    and returns the statements it ran, for dbt's compiled output. With
    kept_types, the table's columns and types by lower-case name (the CSV's
    columns are the same), the table keeps its columns, in its own order and
    with its own types; with none, the table gets the CSV's columns, in the
    CSV's order, with dbt's types. With no_rows, no value goes into staging, so
    the table gets its columns and no rows. -#}
{% macro continuo_trino_seed_load(model, agate_table, target, staging, kept_types, no_rows) %}
  {%- set quote_seed_column = model['config'].get('quote_columns', None) -%}
  {%- set csv_columns = [] -%}
  {%- for col_name in agate_table.column_names -%}
    {%- do csv_columns.append(col_name | string) -%}
  {%- endfor -%}

  {#- The table's columns: (quoted name, type). -#}
  {%- set columns = [] -%}
  {%- if kept_types is not none -%}
    {%- for pair in kept_types.items() -%}
      {%- do columns.append((adapter.quote(pair[0]), pair[1])) -%}
    {%- endfor -%}
  {%- else -%}
    {%- set column_override = model['config'].get('column_types', {}) -%}
    {%- for name in csv_columns -%}
      {%- set type = column_override.get(name, adapter.convert_type(agate_table, loop.index0)) -%}
      {%- do columns.append((adapter.quote_seed_column(name, quote_seed_column), type)) -%}
    {%- endfor -%}
  {%- endif -%}

  {%- set statements = [] -%}

  {#- Lower case, as Trino names the table, so a seed whose schema or alias
      config changes case still finds its own leftover staging table. -#}
  {%- set mark = ('continuo seed load: staging table of ' ~ target.schema ~ '.' ~ target.identifier) | lower -%}
  {#- Read from the warehouse, not dbt's relation cache, which misses a table
      created after the run started. -#}
  {%- set staging_comment = continuo_trino_seed_load_table_comment(staging) -%}
  {%- if staging_comment is not none and staging_comment != mark -%}
    {%- do exceptions.raise_compiler_error(
          "continuo seed load: " ~ staging.render() ~ " already exists and is not a staging table continuo created ("
          ~ "its comment is not '" ~ mark ~ "'), so the load of " ~ target.render()
          ~ " stops before it touches it; rename that table") -%}
  {%- endif -%}

  {%- set create_staging -%}
    create or replace table {{ staging.render() }} (
      {%- for name in csv_columns -%}
        {{ adapter.quote_seed_column(name, quote_seed_column) }} varchar{% if not loop.last %}, {% endif %}
      {%- endfor -%}
    ) comment '{{ mark | replace("'", "''") }}'
  {%- endset -%}
  {%- do continuo_trino_seed_load_run(create_staging) -%}
  {%- do statements.append(create_staging) -%}

  {%- set cols_sql = get_seed_column_quoted_csv(model, agate_table.column_names) -%}
  {%- for chunk in ([] if no_rows else agate_table.rows) | batch(get_batch_size()) -%}
    {%- set insert -%}
      insert into {{ staging.render() }} ({{ cols_sql }}) values
      {% for row in chunk -%}
        ({%- for value in row -%}
          {{ continuo_trino_seed_load_text(value) }}{% if not loop.last %}, {% endif %}
        {%- endfor -%}){% if not loop.last %},{% endif %}
      {% endfor -%}
    {%- endset -%}
    {%- do continuo_trino_seed_load_run(insert) -%}
    {%- if loop.first -%}{%- do statements.append(insert) -%}{%- endif -%}
  {%- endfor -%}

  {%- set replace -%}
    create or replace table {{ target.render() }} {{ continuo_trino_seed_load_properties() }} as
    select
      {%- for column in columns %}
      {{ continuo_trino_seed_load_cast(column[0], column[1]) }} as {{ column[0] }}
      {%- if not loop.last -%},{%- endif -%}
      {%- endfor %}
    from {{ staging.render() }}
  {%- endset -%}
  {%- do continuo_trino_seed_load_run(replace) -%}
  {%- do statements.append(replace) -%}

  {%- set drop_staging -%}
    drop table if exists {{ staging.render() }}
  {%- endset -%}
  {%- do continuo_trino_seed_load_run(drop_staging) -%}
  {%- do statements.append(drop_staging) -%}

  {{ return(statements | join(';\n') ~ ';') }}
{% endmacro %}


{#- The table's WITH clause, from the seed's config as dbt-trino reads it: its
    properties, with file_format as the format and table_format as the type
    when properties sets neither; empty when there are none. Built here rather
    than through dbt-trino's properties(), whose arguments differ between
    dbt-trino versions. -#}
{% macro continuo_trino_seed_load_properties() %}
  {%- set props = {} -%}
  {%- do props.update(config.get('properties') or {}) -%}
  {%- if config.get('file_format') and 'format' not in props -%}
    {%- do props.update({'format': "'" ~ config.get('file_format') ~ "'"}) -%}
  {%- endif -%}
  {%- if config.get('table_format') and 'type' not in props -%}
    {%- do props.update({'type': "'" ~ config.get('table_format') ~ "'"}) -%}
  {%- endif -%}
  {%- if not props -%}
    {{ return('') }}
  {%- endif -%}
  {%- set pairs = [] -%}
  {%- for key, value in props.items() -%}
    {%- do pairs.append(key ~ ' = ' ~ value) -%}
  {%- endfor -%}
  {{ return('WITH (' ~ (pairs | join(', ')) ~ ')') }}
{% endmacro %}


{#- Runs sql as one statement of the load. dbt-trino runs every statement in
    autocommit, so each one commits on its own: the seed's table changes only
    in the one CREATE OR REPLACE TABLE ... AS SELECT. -#}
{% macro continuo_trino_seed_load_run(sql) %}
  {%- call statement('continuo_seed_load') -%}
    {{ sql }}
  {%- endcall -%}
{% endmacro %}


{#- The type of every column of relation, in the table's order, by lower-case
    name, as the warehouse states it (varchar, decimal(10,2),
    timestamp(3) with time zone, ...). -#}
{% macro continuo_trino_seed_load_column_types(relation) %}
  {%- set sql -%}
    select column_name, data_type
    from {{ relation.information_schema() }}.columns
    where table_schema = '{{ relation.schema | lower | replace("'", "''") }}'
      and table_name = '{{ relation.identifier | lower | replace("'", "''") }}'
    order by ordinal_position
  {%- endset -%}
  {%- set types = {} -%}
  {%- for row in run_query(sql) -%}
    {%- do types.update({(row[0] | lower): (row[1] | lower)}) -%}
  {%- endfor -%}
  {{ return(types) }}
{% endmacro %}


{#- The comment of relation, '' when it has none, or none when the warehouse
    holds no table of that name. -#}
{% macro continuo_trino_seed_load_table_comment(relation) %}
  {%- set sql -%}
    select comment
    from system.metadata.table_comments
    where catalog_name = '{{ relation.database | lower | replace("'", "''") }}'
      and schema_name = '{{ relation.schema | lower | replace("'", "''") }}'
      and table_name = '{{ relation.identifier | lower | replace("'", "''") }}'
  {%- endset -%}
  {%- set rows = run_query(sql).rows -%}
  {%- if (rows | length) == 0 -%}
    {{ return(none) }}
  {%- endif -%}
  {{ return((rows[0][0] if rows[0][0] is not none else '') | string) }}
{% endmacro %}


{#- value, one value of a CSV row, as a varchar literal, or NULL. dbt reads a
    column of only true and false as booleans, which render in lower case
    (true, false), so a column the table keeps as varchar holds true and false
    rather than Python's True and False. -#}
{% macro continuo_trino_seed_load_text(value) %}
  {%- if value is none -%}
    {{ return('NULL') }}
  {%- endif -%}
  {%- if value is sameas true or value is sameas false -%}
    {{ return("'" ~ ((value | string) | lower) ~ "'") }}
  {%- endif -%}
  {{ return("'" ~ ((value | string) | replace("'", "''")) ~ "'") }}
{% endmacro %}


{#- The staged column (its quoted name) as a value of type: parsed for json,
    and cast to type otherwise, which fails on a value that is not a value of
    the type. A cast to varchar(n) or char(n) would cut a longer value, so a
    value longer than n fails the statement first. A decimal is rounded to its
    column's scale, as Postgres rounds it. type is matched in lower case and
    without surrounding blanks, since a seed's column_types may spell it
    VARCHAR(3) or JSON. -#}
{% macro continuo_trino_seed_load_cast(column, type) %}
  {%- set type = (type | string | trim | lower) -%}
  {%- if type == 'json' -%}
    {{ return('json_parse(' ~ column ~ ')') }}
  {%- endif -%}
  {%- set bounded = modules.re.match('^(var)?char *[(] *([0-9]+) *[)]$', type) -%}
  {%- if bounded -%}
    {%- set message = "continuo seed load: a value of " ~ column ~ " is longer than " ~ bounded.group(2)
                      ~ " characters, the length of its " ~ type ~ " column" -%}
    {{ return('CAST(IF(' ~ column ~ ' IS NULL OR length(' ~ column ~ ') <= ' ~ bounded.group(2) ~ ', ' ~ column
              ~ ", fail('" ~ (message | replace("'", "''")) ~ "')) AS " ~ type ~ ')') }}
  {%- endif -%}
  {#- dbt writes a whole number it read as 3.0 that way, and a date it read as a
      datetime with its time, which a cast from text to an integer or a date
      refuses; they go through decimal and timestamp, as Postgres takes 3.0
      into an integer column and a datetime into a date column. -#}
  {%- if type in ['tinyint', 'smallint', 'integer', 'int', 'bigint'] -%}
    {{ return('CAST(CAST(' ~ column ~ ' AS decimal(38, 10)) AS ' ~ type ~ ')') }}
  {%- elif type == 'date' -%}
    {{ return('CAST(CAST(' ~ column ~ ' AS timestamp(6)) AS date)') }}
  {%- endif -%}
  {{ return('CAST(' ~ column ~ ' AS ' ~ type ~ ')') }}
{% endmacro %}
