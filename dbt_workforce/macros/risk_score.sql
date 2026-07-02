{#
  Calculate a weighted attrition risk score from individual signal columns.
  Each signal is expected to be a value between 0 and 1.
  Returns a score between 0 and 100.
#}

{% macro risk_score(tenure_signal, perf_signal, comp_signal, promo_signal) %}
    ROUND(
        (
            {{ tenure_signal }} * 0.20
            + {{ perf_signal }} * 0.25
            + {{ comp_signal }} * 0.30
            + {{ promo_signal }} * 0.25
        ) * 100,
        2
    )
{% endmacro %}
