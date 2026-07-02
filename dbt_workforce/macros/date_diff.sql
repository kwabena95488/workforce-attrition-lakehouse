{#
  Calculate the difference between two dates in the specified unit.
  Wraps Spark's datediff and months_between for consistent usage.
#}

{% macro date_diff(start_date, end_date, unit='days') %}
    {% if unit == 'days' %}
        DATEDIFF({{ end_date }}, {{ start_date }})
    {% elif unit == 'months' %}
        CAST(MONTHS_BETWEEN({{ end_date }}, {{ start_date }}) AS INT)
    {% elif unit == 'years' %}
        CAST(MONTHS_BETWEEN({{ end_date }}, {{ start_date }}) / 12 AS DECIMAL(10, 2))
    {% else %}
        DATEDIFF({{ end_date }}, {{ start_date }})
    {% endif %}
{% endmacro %}
