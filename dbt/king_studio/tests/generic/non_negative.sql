{# Fails on rows where the column is below 0 (spend, impressions, installs, revenue ...). #}
{% test non_negative(model, column_name) %}
select {{ column_name }}
from {{ model }}
where {{ column_name }} < 0
{% endtest %}
