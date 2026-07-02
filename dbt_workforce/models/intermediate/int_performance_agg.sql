WITH reviews AS (

    SELECT * FROM {{ ref('stg_reviews') }}

),

review_stats AS (

    SELECT
        employee_id,
        COUNT(*) AS total_reviews,
        ROUND(AVG(performance_rating), 2) AS avg_rating,
        MIN(performance_rating) AS min_rating,
        MAX(performance_rating) AS max_rating,
        ROUND(AVG(goals_met_pct), 2) AS avg_goals_met,
        SUM(CASE WHEN performance_rating <= 2 THEN 1 ELSE 0 END) AS low_rating_count,
        SUM(CASE WHEN performance_rating >= 4 THEN 1 ELSE 0 END) AS high_rating_count
    FROM reviews
    GROUP BY employee_id

),

latest_review AS (

    SELECT
        employee_id,
        performance_rating AS latest_rating,
        goals_met_pct AS latest_goals_met,
        review_period AS latest_review_period,
        ROW_NUMBER() OVER (
            PARTITION BY employee_id
            ORDER BY review_period DESC
        ) AS rn
    FROM reviews

),

rating_trend AS (

    SELECT
        employee_id,
        performance_rating,
        review_period,
        LAG(performance_rating) OVER (
            PARTITION BY employee_id
            ORDER BY review_period
        ) AS prev_rating
    FROM reviews

),

trend_summary AS (

    SELECT
        employee_id,
        SUM(CASE WHEN performance_rating > prev_rating THEN 1 ELSE 0 END) AS improving_count,
        SUM(CASE WHEN performance_rating < prev_rating THEN 1 ELSE 0 END) AS declining_count,
        SUM(CASE WHEN prev_rating IS NOT NULL THEN 1 ELSE 0 END) AS comparable_periods
    FROM rating_trend
    GROUP BY employee_id

)

SELECT
    rs.employee_id,
    rs.total_reviews,
    rs.avg_rating,
    rs.min_rating,
    rs.max_rating,
    rs.avg_goals_met,
    rs.low_rating_count,
    rs.high_rating_count,
    lr.latest_rating,
    lr.latest_goals_met,
    lr.latest_review_period,
    COALESCE(ts.improving_count, 0) AS improving_periods,
    COALESCE(ts.declining_count, 0) AS declining_periods,
    CASE
        WHEN COALESCE(ts.comparable_periods, 0) = 0 THEN 'insufficient_data'
        WHEN ts.improving_count > ts.declining_count THEN 'improving'
        WHEN ts.declining_count > ts.improving_count THEN 'declining'
        ELSE 'stable'
    END AS performance_trend
FROM review_stats rs
LEFT JOIN latest_review lr
    ON rs.employee_id = lr.employee_id
    AND lr.rn = 1
LEFT JOIN trend_summary ts
    ON rs.employee_id = ts.employee_id
