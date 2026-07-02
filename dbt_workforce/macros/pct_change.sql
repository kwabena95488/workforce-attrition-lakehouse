{#
  Calculate percentage change between two values.
  Returns NULL if the old value is zero to avoid division errors.
#}

{% macro pct_change(old_value, new_value) %}
    CASE
        WHEN {{ old_value }} = 0 THEN NULL
        ELSE ROUND(({{ new_value }} - {{ old_value }}) / {{ old_value }} * 100, 2)
    END
{% endmacro %}
