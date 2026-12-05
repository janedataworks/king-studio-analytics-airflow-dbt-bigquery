{#
  Dataset (schema) name of a model.
  dbt's default would give <target dataset>_<custom schema>, e.g. dev_dbt_stg_marketing.
  Here: prod -> stg_marketing, any other target (dev) -> dev_stg_marketing.
  Same code, the target alone decides where data is written.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- elif target.name == 'prod' -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        dev_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
