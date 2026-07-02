WITH employees AS (

    SELECT * FROM {{ ref('stg_employees') }}

),

compensation AS (

    SELECT * FROM {{ ref('stg_compensation') }}

),

departments AS (

    SELECT * FROM {{ ref('stg_departments') }}

),

dept_salary_stats AS (

    SELECT
        department_id,
        AVG(current_salary) AS dept_avg_salary,
        PERCENTILE_APPROX(current_salary, 0.25) AS dept_p25_salary,
        PERCENTILE_APPROX(current_salary, 0.50) AS dept_median_salary,
        PERCENTILE_APPROX(current_salary, 0.75) AS dept_p75_salary,
        MIN(current_salary) AS dept_min_salary,
        MAX(current_salary) AS dept_max_salary,
        STDDEV(current_salary) AS dept_salary_stddev
    FROM employees
    GROUP BY department_id

),

comp_history AS (

    SELECT
        employee_id,
        COUNT(*) AS total_changes,
        SUM(CASE WHEN change_reason = 'Promotion' THEN 1 ELSE 0 END) AS promotion_changes,
        SUM(CASE WHEN change_reason = 'Annual Merit' THEN 1 ELSE 0 END) AS merit_changes,
        SUM(CASE WHEN change_reason = 'Retention' THEN 1 ELSE 0 END) AS retention_changes,
        MIN(previous_salary) AS earliest_salary,
        MAX(new_salary) AS peak_salary,
        MAX(effective_date) AS last_change_date
    FROM compensation
    GROUP BY employee_id

),

employee_comp AS (

    SELECT
        e.employee_id,
        e.department_id,
        e.current_salary,
        e.job_level,
        {{ salary_band('e.current_salary') }} AS salary_band,
        ds.dept_avg_salary,
        ds.dept_median_salary,
        ds.dept_p25_salary,
        ds.dept_p75_salary,
        CASE
            WHEN ds.dept_avg_salary = 0 THEN NULL
            ELSE ROUND(e.current_salary / ds.dept_avg_salary, 2)
        END AS compa_ratio,
        ch.total_changes,
        ch.promotion_changes,
        ch.merit_changes,
        ch.retention_changes,
        ch.earliest_salary,
        ch.peak_salary,
        ch.last_change_date,
        CASE
            WHEN ch.earliest_salary IS NULL OR ch.earliest_salary = 0 THEN NULL
            ELSE ROUND(
                (e.current_salary - ch.earliest_salary) / ch.earliest_salary * 100,
                2
            )
        END AS total_salary_growth_pct
    FROM employees e
    LEFT JOIN dept_salary_stats ds
        ON e.department_id = ds.department_id
    LEFT JOIN comp_history ch
        ON e.employee_id = ch.employee_id

)

SELECT * FROM employee_comp
