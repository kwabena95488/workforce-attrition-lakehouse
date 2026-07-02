WITH source AS (

    SELECT * FROM {{ source('silver', 'employee_tenure') }}

),

renamed AS (

    SELECT
        CAST(employee_id AS INT)        AS employee_id,
        CAST(dept AS INT)               AS department_id,
        CAST(hire_date AS DATE)         AS hire_date,
        CAST(salary AS DECIMAL(12, 2))  AS current_salary,
        CAST(level AS STRING)           AS job_level,
        CAST(location AS STRING)        AS work_location,
        CAST(manager_id AS INT)         AS manager_id
    FROM source

)

SELECT * FROM renamed
