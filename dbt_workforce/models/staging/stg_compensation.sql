WITH source AS (

    SELECT * FROM {{ source('silver', 'compensation_history') }}

),

renamed AS (

    SELECT
        CAST(change_id AS INT)                  AS change_id,
        CAST(employee_id AS INT)                AS employee_id,
        CAST(effective_date AS DATE)            AS effective_date,
        CAST(old_salary AS DECIMAL(12, 2))      AS previous_salary,
        CAST(new_salary AS DECIMAL(12, 2))      AS new_salary,
        CAST(reason AS STRING)                  AS change_reason,
        CAST(change_sequence AS INT)            AS change_sequence,
        CAST(change_pct AS DECIMAL(8, 2))       AS change_pct,
        CAST(days_since_prev_change AS INT)     AS days_since_prev_change,
        CAST(days_until_next_change AS INT)     AS days_until_next_change
    FROM source

)

SELECT * FROM renamed
