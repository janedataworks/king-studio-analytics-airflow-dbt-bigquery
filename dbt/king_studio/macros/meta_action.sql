{#
  Value of one action_type from a Meta array of {action_type, value} (actions, action_values).
  A subquery keeps one output row per input row: a JOIN UNNEST would repeat the row once per
  array element and multiply spend. Missing action -> 0.
#}
{% macro meta_action(array_path, action_type) -%}
    coalesce((
        select sum(safe_cast(json_value(a, '$.value') as numeric))
        from unnest(json_query_array(payload, '{{ array_path }}')) as a
        where json_value(a, '$.action_type') = '{{ action_type }}'
    ), 0)
{%- endmacro %}
