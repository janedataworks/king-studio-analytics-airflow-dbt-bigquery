{#
  Overrides dbt's built-in macro that applies a test's `where` config.
  where: "run_window:<column>"  -> test only the dates of this run (same window as the models, see run_window).
  Any other where string is used as is, like dbt's default.
#}
{% macro get_where_subquery(relation) -%}
    {%- set where = config.get('where') -%}
    {%- if where and where.startswith('run_window:') -%}
        {%- set where = run_window(where.split(':', 1)[1]) -%}
    {%- endif -%}
    {%- if where -%}
        {%- set filtered -%}
            (select * from {{ relation }} where {{ where }}) dbt_subquery
        {%- endset -%}
        {%- do return(filtered) -%}
    {%- else -%}
        {%- do return(relation) -%}
    {%- endif -%}
{%- endmacro %}
