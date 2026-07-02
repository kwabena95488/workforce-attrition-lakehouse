WITH source AS (

    SELECT * FROM {{ source('silver', 'employee_tenure') }}

),

terminated_only AS (

    SELECT
        CAST(employee_id AS INT)        AS employee_id,
        CAST(term_date AS DATE)         AS termination_date,
        CAST(term_reason AS STRING)     AS termination_reason,
        CAST(term_voluntary AS BOOLEAN) AS is_voluntary
    FROM source
    WHERE employment_status = 'Terminated'

)

SELECT * FROM terminated_only
