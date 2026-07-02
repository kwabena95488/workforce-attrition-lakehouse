{{
    config(
        materialized='table'
    )
}}

WITH employees AS (

    SELECT * FROM {{ ref('stg_employees') }}

),

departments AS (

    SELECT * FROM {{ ref('stg_departments') }}

),

tenure AS (

    SELECT * FROM {{ ref('int_employee_tenure') }}

),

performance AS (

    SELECT * FROM {{ ref('int_performance_agg') }}

),

compensation AS (

    SELECT * FROM {{ ref('int_compensation_bands') }}

),

terminations AS (

    SELECT * FROM {{ ref('stg_terminations') }}

)

SELECT
    e.employee_id,
    e.hire_date,
    e.current_salary,
    e.job_level,
    e.work_location,
    e.manager_id,

    -- Department attributes
    d.department_id,
    d.department_name,
    d.division,
    d.cost_center,
    d.annual_budget AS department_budget,

    -- Tenure attributes
    t.is_active,
    t.tenure_days,
    t.tenure_years,
    t.promotion_count,
    t.years_per_promotion,
    t.first_promotion_date,
    t.last_promotion_date,

    -- Performance attributes
    p.total_reviews,
    p.avg_rating,
    p.latest_rating,
    p.latest_goals_met,
    p.latest_review_period,
    p.performance_trend,
    p.low_rating_count,
    p.high_rating_count,

    -- Compensation attributes
    c.salary_band,
    c.compa_ratio,
    c.dept_avg_salary,
    c.dept_median_salary,
    c.total_changes AS total_comp_changes,
    c.promotion_changes AS comp_promotion_changes,
    c.earliest_salary,
    c.peak_salary,
    c.total_salary_growth_pct,

    -- Termination attributes
    term.termination_date,
    term.termination_reason,
    term.is_voluntary

FROM employees e
LEFT JOIN departments d
    ON e.department_id = d.department_id
LEFT JOIN tenure t
    ON e.employee_id = t.employee_id
LEFT JOIN performance p
    ON e.employee_id = p.employee_id
LEFT JOIN compensation c
    ON e.employee_id = c.employee_id
LEFT JOIN terminations term
    ON e.employee_id = term.employee_id
