{#
  Assign a salary band label based on annual salary amount.
  Bands align with typical corporate compensation structures.
#}

{% macro salary_band(salary_column) %}
    CASE
        WHEN {{ salary_column }} < 50000  THEN 'Entry'
        WHEN {{ salary_column }} < 80000  THEN 'Mid'
        WHEN {{ salary_column }} < 120000 THEN 'Senior'
        WHEN {{ salary_column }} < 170000 THEN 'Staff'
        WHEN {{ salary_column }} < 250000 THEN 'Principal'
        ELSE 'Executive'
    END
{% endmacro %}
