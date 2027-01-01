{% set answer = run_query("select 42 as of_the_template") %}
select {% if execute %}{{ answer.columns[0].values()[0] }}{% endif %} as answer
