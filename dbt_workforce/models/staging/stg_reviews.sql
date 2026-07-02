WITH source AS (

    SELECT * FROM {{ source('silver', 'performance_summary') }}

),

renamed AS (

    SELECT
        CAST(employee_id AS INT)            AS employee_id,
        CAST(period AS STRING)              AS review_period,
        CAST(avg_rating AS DECIMAL(5, 2))   AS performance_rating,
        CAST(avg_goals_met AS DECIMAL(5, 2)) AS goals_met_pct,
        CAST(review_count AS INT)           AS review_count,
        CAST(prev_period_rating AS DECIMAL(5, 2)) AS prev_period_rating,
        CAST(rating_delta AS DECIMAL(5, 2)) AS rating_delta,
        CAST(recency_rank AS INT)           AS recency_rank,
        CAST(dept_rating_rank AS INT)       AS dept_rating_rank
    FROM source

)

SELECT * FROM renamed
