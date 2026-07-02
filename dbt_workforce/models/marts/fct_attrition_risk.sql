{{
    config(
        materialized='table'
    )
}}

WITH tenure AS (

    SELECT * FROM {{ ref('int_employee_tenure') }}

),

performance AS (

    SELECT * FROM {{ ref('int_performance_agg') }}

),

compensation AS (

    SELECT * FROM {{ ref('int_compensation_bands') }}

),

risk_signals AS (

    SELECT
        t.employee_id,
        t.is_active,
        t.tenure_years,
        t.promotion_count,
        t.years_per_promotion,

        -- Tenure risk: very short (<1yr) or very long (>10yr) tenures are higher risk
        CASE
            WHEN t.tenure_years < 1.0 THEN 0.7
            WHEN t.tenure_years < 2.0 THEN 0.5
            WHEN t.tenure_years BETWEEN 2.0 AND 5.0 THEN 0.2
            WHEN t.tenure_years BETWEEN 5.0 AND 10.0 THEN 0.3
            ELSE 0.5
        END AS tenure_risk_signal,

        -- Performance risk: low ratings and declining trends increase risk
        CASE
            WHEN p.latest_rating <= 2 THEN 0.8
            WHEN p.latest_rating = 3 AND p.performance_trend = 'declining' THEN 0.6
            WHEN p.latest_rating = 3 THEN 0.4
            WHEN p.latest_rating = 4 AND p.performance_trend = 'declining' THEN 0.3
            WHEN p.latest_rating >= 4 THEN 0.1
            ELSE 0.5
        END AS performance_risk_signal,

        -- Compensation risk: below-average pay relative to department
        CASE
            WHEN c.compa_ratio IS NULL THEN 0.5
            WHEN c.compa_ratio < 0.80 THEN 0.9
            WHEN c.compa_ratio < 0.90 THEN 0.7
            WHEN c.compa_ratio < 1.00 THEN 0.4
            WHEN c.compa_ratio < 1.10 THEN 0.2
            ELSE 0.1
        END AS compensation_risk_signal,

        -- Promotion velocity risk: stagnation increases flight risk
        CASE
            WHEN t.promotion_count = 0 AND t.tenure_years > 3.0 THEN 0.8
            WHEN t.promotion_count = 0 AND t.tenure_years > 1.5 THEN 0.5
            WHEN t.years_per_promotion IS NOT NULL AND t.years_per_promotion > 4.0 THEN 0.6
            WHEN t.years_per_promotion IS NOT NULL AND t.years_per_promotion > 2.5 THEN 0.3
            ELSE 0.15
        END AS promotion_risk_signal,

        p.avg_rating,
        p.latest_rating,
        p.performance_trend,
        c.compa_ratio,
        c.salary_band,
        c.current_salary

    FROM tenure t
    LEFT JOIN performance p
        ON t.employee_id = p.employee_id
    LEFT JOIN compensation c
        ON t.employee_id = c.employee_id
    WHERE t.is_active = TRUE

),

scored AS (

    SELECT
        *,
        {{ risk_score(
            'tenure_risk_signal',
            'performance_risk_signal',
            'compensation_risk_signal',
            'promotion_risk_signal'
        ) }} AS attrition_risk_score,
        CASE
            WHEN {{ risk_score(
                'tenure_risk_signal',
                'performance_risk_signal',
                'compensation_risk_signal',
                'promotion_risk_signal'
            ) }} >= 70 THEN 'Critical'
            WHEN {{ risk_score(
                'tenure_risk_signal',
                'performance_risk_signal',
                'compensation_risk_signal',
                'promotion_risk_signal'
            ) }} >= 50 THEN 'High'
            WHEN {{ risk_score(
                'tenure_risk_signal',
                'performance_risk_signal',
                'compensation_risk_signal',
                'promotion_risk_signal'
            ) }} >= 30 THEN 'Medium'
            ELSE 'Low'
        END AS risk_category
    FROM risk_signals

)

SELECT * FROM scored
