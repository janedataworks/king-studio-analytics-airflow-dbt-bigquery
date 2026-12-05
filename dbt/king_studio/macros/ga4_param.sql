{#
  One value from a GA4 key-value array (event_params or user_properties), as a scalar subquery:
  the event row stays one row (a JOIN UNNEST would repeat it once per parameter).

  GA4 stores each value in one of string_value / int_value / double_value / float_value.
  kind says where to read it and what type to return:
    string    string_value
    int       int_value
    float     double / float / int value          -> FLOAT64
    num       any numeric or numeric string        -> FLOAT64 (price, value: sent both ways)
    int_str   int_value or an integer string       -> INT64   (position, resource_amount)
    any       whatever is set, as text             -> STRING  (params not seen in the data yet)
#}
{% macro ga4_param(key, kind='string', array='event_params') -%}
    {%- set v = 'p.value' -%}
    {%- if kind == 'int' -%}
        {%- set expr = v ~ '.int_value' -%}
    {%- elif kind == 'float' -%}
        {%- set expr = 'coalesce(' ~ v ~ '.double_value, ' ~ v ~ '.float_value, cast(' ~ v ~ '.int_value as float64))' -%}
    {%- elif kind == 'num' -%}
        {%- set expr = 'coalesce(' ~ v ~ '.double_value, ' ~ v ~ '.float_value, cast(' ~ v ~ '.int_value as float64), safe_cast(' ~ v ~ '.string_value as float64))' -%}
    {%- elif kind == 'int_str' -%}
        {%- set expr = 'coalesce(' ~ v ~ '.int_value, safe_cast(' ~ v ~ '.string_value as int64))' -%}
    {%- elif kind == 'any' -%}
        {%- set expr = 'coalesce(' ~ v ~ '.string_value, cast(' ~ v ~ '.int_value as string), cast(' ~ v ~ '.double_value as string), cast(' ~ v ~ '.float_value as string))' -%}
    {%- else -%}
        {%- set expr = v ~ '.string_value' -%}
    {%- endif -%}
    (select any_value({{ expr }}) from unnest({{ array }}) as p where p.key = '{{ key }}')
{%- endmacro %}
