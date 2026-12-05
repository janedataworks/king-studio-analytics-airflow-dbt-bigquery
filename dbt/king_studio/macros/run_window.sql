{#
  Date filter for incremental models: the report / event dates this run re-writes.
  Airflow passes --vars '{start_date: ..., end_date: ...}' (the same window its ingest tasks loaded).
  Without vars (manual dbt run): the 3 days before today, like the daily schedule.
#}
{% macro run_window(column) -%}
    {%- set start_date = var('start_date') -%}
    {%- set end_date = var('end_date') -%}
    {%- if start_date and end_date -%}
        {{ column }} between date('{{ start_date }}') and date('{{ end_date }}')
    {%- else -%}
        {{ column }} between date_sub(current_date(), interval 3 day) and date_sub(current_date(), interval 1 day)
    {%- endif -%}
{%- endmacro %}
