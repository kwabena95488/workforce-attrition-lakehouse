WITH employees AS (

    SELECT * FROM {{ ref('stg_employees') }}

),

terminations AS (

    SELECT * FROM {{ ref('stg_terminations') }}

),

compensation AS (

    SELECT * FROM {{ ref('stg_compensation') }}

),

promotions AS (

    SELECT
        employee_id,
        COUNT(*) AS promotion_count,
        MIN(effective_date) AS first_change_date,
        MAX(effective_date) AS last_change_date
    FROM compensation
    WHERE change_reason = 'Promotion'
    GROUP BY employee_id

),

tenure_calc AS (

    SELECT
        e.employee_id,
        e.hire_date,
        t.termination_date,
        t.is_voluntary,
        CASE
            WHEN t.termination_date IS NOT NULL THEN FALSE
            ELSE TRUE
        END AS is_active,
        {{ date_diff('e.hire_date', 'COALESCE(t.termination_date, CURRENT_DATE())', 'days') }} AS tenure_days,
        {{ date_diff('e.hire_date', 'COALESCE(t.termination_date, CURRENT_DATE())', 'years') }} AS tenure_years,
        COALESCE(p.promotion_count, 0) AS promotion_count,
        p.first_change_date AS first_promotion_date,
        p.last_change_date AS last_promotion_date,
        CASE
            WHEN COALESCE(p.promotion_count, 0) = 0 THEN NULL
            ELSE {{ date_diff('e.hire_date', 'COALESCE(t.termination_date, CURRENT_DATE())', 'years') }}
                / p.promotion_count
        END AS years_per_promotion
    FROM employees e
    LEFT JOIN terminations t
        ON e.employee_id = t.employee_id
    LEFT JOIN promotions p
        ON e.employee_id = p.employee_id

)

SELECT * FROM tenure_calc
