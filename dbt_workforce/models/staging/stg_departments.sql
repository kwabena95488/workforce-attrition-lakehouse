WITH source AS (

    SELECT * FROM {{ source('bronze', 'departments') }}

),

renamed AS (

    SELECT
        CAST(dept_id AS INT)                AS department_id,
        CAST(name AS STRING)                AS department_name,
        CAST(cost_center AS STRING)         AS cost_center,
        CAST(division AS STRING)            AS division,
        CAST(budget AS DECIMAL(14, 2))      AS annual_budget
    FROM source

)

SELECT * FROM renamed
