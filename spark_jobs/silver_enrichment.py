"""Silver layer enrichment: bronze Parquet to analytics-ready silver tables.

Reads bronze layer data, applies window functions (LAG, LEAD, ROW_NUMBER, RANK),
CTEs for attrition risk scoring, cross-dataset joins, and compensation band analysis.
Writes enriched tables to data/lake/silver/ as Parquet.
"""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from spark_jobs.utils.spark_session import get_spark_session
from spark_jobs.utils.data_quality import assert_row_count

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
BRONZE_DIR = PROJECT_ROOT / "data" / "lake" / "bronze"
SILVER_DIR = PROJECT_ROOT / "data" / "lake" / "silver"


# ---------------------------------------------------------------------------
# Load bronze tables
# ---------------------------------------------------------------------------

def load_bronze_tables(spark: SparkSession) -> dict[str, DataFrame]:
    """Load all bronze Parquet tables and register as temp views.

    Args:
        spark: Active SparkSession.

    Returns:
        Dict mapping table name to DataFrame.
    """
    tables = {}
    for name in ["employees", "performance_reviews", "departments",
                 "compensation_changes", "terminations"]:
        path = str(BRONZE_DIR / name)
        df = spark.read.parquet(path)
        df.createOrReplaceTempView(name)
        tables[name] = df
        logger.info("Loaded bronze.%s: %d rows", name, df.count())
    return tables


# ---------------------------------------------------------------------------
# Silver table: employee_tenure
# ---------------------------------------------------------------------------

def build_employee_tenure(spark: SparkSession) -> DataFrame:
    """Build employee tenure table with window functions.

    Uses ROW_NUMBER for latest record selection, date arithmetic for tenure,
    and RANK for tenure ranking within departments.
    """
    df = spark.sql("""
        WITH tenure_base AS (
            SELECT
                e.employee_id,
                e.dept,
                e.hire_date,
                e.salary,
                e.level,
                e.location,
                e.manager_id,
                d.name AS dept_name,
                d.division,
                t.term_date,
                t.reason AS term_reason,
                t.voluntary AS term_voluntary,
                CASE
                    WHEN t.term_date IS NOT NULL THEN DATEDIFF(t.term_date, e.hire_date)
                    ELSE DATEDIFF(CURRENT_DATE(), e.hire_date)
                END AS tenure_days
            FROM employees e
            LEFT JOIN departments d ON e.dept = d.dept_id
            LEFT JOIN terminations t ON e.employee_id = t.employee_id
        ),
        tenure_ranked AS (
            SELECT
                *,
                ROUND(tenure_days / 365.25, 2) AS tenure_years,
                CASE
                    WHEN t.term_date IS NOT NULL THEN 'Terminated'
                    ELSE 'Active'
                END AS employment_status,
                RANK() OVER (
                    PARTITION BY dept
                    ORDER BY tenure_days DESC
                ) AS tenure_rank_in_dept,
                ROW_NUMBER() OVER (
                    PARTITION BY dept
                    ORDER BY tenure_days DESC
                ) AS tenure_row_in_dept
            FROM tenure_base t
        )
        SELECT
            employee_id,
            dept,
            dept_name,
            division,
            hire_date,
            salary,
            level,
            location,
            manager_id,
            term_date,
            term_reason,
            term_voluntary,
            tenure_days,
            tenure_years,
            employment_status,
            tenure_rank_in_dept,
            tenure_row_in_dept
        FROM tenure_ranked
    """)

    assert_row_count(df, min_rows=1, label="silver_employee_tenure")
    output_path = str(SILVER_DIR / "employee_tenure")
    df.write.mode("overwrite").partitionBy("division").parquet(output_path)
    logger.info("Wrote %d rows to silver.employee_tenure", df.count())
    return df


# ---------------------------------------------------------------------------
# Silver table: compensation_history
# ---------------------------------------------------------------------------

def build_compensation_history(spark: SparkSession) -> DataFrame:
    """Build compensation history with LAG/LEAD window functions.

    Tracks previous and next salary changes per employee, calculates
    promotion velocity (days between changes), and change percentages.
    """
    df = spark.sql("""
        WITH ordered_changes AS (
            SELECT
                c.change_id,
                c.employee_id,
                c.effective_date,
                c.old_salary,
                c.new_salary,
                c.reason,
                e.level,
                e.dept,
                d.name AS dept_name,
                ROW_NUMBER() OVER (
                    PARTITION BY c.employee_id
                    ORDER BY c.effective_date
                ) AS change_sequence,
                LAG(c.new_salary) OVER (
                    PARTITION BY c.employee_id
                    ORDER BY c.effective_date
                ) AS prev_salary,
                LAG(c.effective_date) OVER (
                    PARTITION BY c.employee_id
                    ORDER BY c.effective_date
                ) AS prev_change_date,
                LEAD(c.effective_date) OVER (
                    PARTITION BY c.employee_id
                    ORDER BY c.effective_date
                ) AS next_change_date,
                LEAD(c.new_salary) OVER (
                    PARTITION BY c.employee_id
                    ORDER BY c.effective_date
                ) AS next_salary
            FROM compensation_changes c
            JOIN employees e ON c.employee_id = e.employee_id
            JOIN departments d ON e.dept = d.dept_id
        )
        SELECT
            change_id,
            employee_id,
            effective_date,
            old_salary,
            new_salary,
            reason,
            level,
            dept,
            dept_name,
            change_sequence,
            prev_salary,
            prev_change_date,
            next_change_date,
            next_salary,
            ROUND((new_salary - old_salary) / old_salary * 100, 2) AS change_pct,
            CASE
                WHEN prev_change_date IS NOT NULL
                THEN DATEDIFF(effective_date, prev_change_date)
                ELSE NULL
            END AS days_since_prev_change,
            CASE
                WHEN next_change_date IS NOT NULL
                THEN DATEDIFF(next_change_date, effective_date)
                ELSE NULL
            END AS days_until_next_change
        FROM ordered_changes
    """)

    assert_row_count(df, min_rows=1, label="silver_compensation_history")
    output_path = str(SILVER_DIR / "compensation_history")
    df.write.mode("overwrite").partitionBy("reason").parquet(output_path)
    logger.info("Wrote %d rows to silver.compensation_history", df.count())
    return df


# ---------------------------------------------------------------------------
# Silver table: performance_summary
# ---------------------------------------------------------------------------

def build_performance_summary(spark: SparkSession) -> DataFrame:
    """Build aggregated performance summary per employee.

    Includes average rating, rating trend via LAG, review counts,
    and ranking within department.
    """
    df = spark.sql("""
        WITH review_agg AS (
            SELECT
                pr.employee_id,
                pr.period,
                AVG(pr.rating) AS avg_rating,
                AVG(pr.goals_met) AS avg_goals_met,
                COUNT(*) AS review_count
            FROM performance_reviews pr
            GROUP BY pr.employee_id, pr.period
        ),
        review_with_trend AS (
            SELECT
                employee_id,
                period,
                avg_rating,
                avg_goals_met,
                review_count,
                LAG(avg_rating) OVER (
                    PARTITION BY employee_id
                    ORDER BY period
                ) AS prev_period_rating,
                LEAD(avg_rating) OVER (
                    PARTITION BY employee_id
                    ORDER BY period
                ) AS next_period_rating,
                ROW_NUMBER() OVER (
                    PARTITION BY employee_id
                    ORDER BY period DESC
                ) AS recency_rank
            FROM review_agg
        ),
        employee_perf AS (
            SELECT
                r.employee_id,
                e.dept,
                e.level,
                r.period,
                ROUND(r.avg_rating, 2) AS avg_rating,
                ROUND(r.avg_goals_met, 2) AS avg_goals_met,
                r.review_count,
                ROUND(r.prev_period_rating, 2) AS prev_period_rating,
                ROUND(r.next_period_rating, 2) AS next_period_rating,
                CASE
                    WHEN r.prev_period_rating IS NOT NULL
                    THEN ROUND(r.avg_rating - r.prev_period_rating, 2)
                    ELSE NULL
                END AS rating_delta,
                r.recency_rank,
                RANK() OVER (
                    PARTITION BY e.dept, r.period
                    ORDER BY r.avg_rating DESC
                ) AS dept_rating_rank
            FROM review_with_trend r
            JOIN employees e ON r.employee_id = e.employee_id
        )
        SELECT * FROM employee_perf
    """)

    assert_row_count(df, min_rows=1, label="silver_performance_summary")
    output_path = str(SILVER_DIR / "performance_summary")
    df.write.mode("overwrite").partitionBy("period").parquet(output_path)
    logger.info("Wrote %d rows to silver.performance_summary", df.count())
    return df


# ---------------------------------------------------------------------------
# Silver table: attrition_risk
# ---------------------------------------------------------------------------

def build_attrition_risk(spark: SparkSession) -> DataFrame:
    """Build attrition risk scores using CTEs with multiple signals.

    Scoring signals:
    - Low recent performance rating
    - Long tenure without promotion (stagnation)
    - No recent compensation change
    - High department turnover rate
    - Low goals_met ratio
    """
    df = spark.sql("""
        WITH latest_review AS (
            SELECT
                employee_id,
                rating AS latest_rating,
                goals_met AS latest_goals_met,
                period AS latest_period
            FROM (
                SELECT
                    employee_id,
                    rating,
                    goals_met,
                    period,
                    ROW_NUMBER() OVER (
                        PARTITION BY employee_id
                        ORDER BY period DESC
                    ) AS rn
                FROM performance_reviews
            ) ranked
            WHERE rn = 1
        ),
        latest_comp AS (
            SELECT
                employee_id,
                effective_date AS last_comp_date,
                reason AS last_comp_reason,
                new_salary AS current_comp_salary,
                DATEDIFF(CURRENT_DATE(), effective_date) AS days_since_last_change
            FROM (
                SELECT
                    employee_id,
                    effective_date,
                    reason,
                    new_salary,
                    ROW_NUMBER() OVER (
                        PARTITION BY employee_id
                        ORDER BY effective_date DESC
                    ) AS rn
                FROM compensation_changes
            ) ranked
            WHERE rn = 1
        ),
        promotion_count AS (
            SELECT
                employee_id,
                COUNT(*) AS num_promotions
            FROM compensation_changes
            WHERE reason = 'Promotion'
            GROUP BY employee_id
        ),
        dept_turnover AS (
            SELECT
                e.dept,
                COUNT(DISTINCT t.employee_id) AS dept_terms,
                COUNT(DISTINCT e.employee_id) AS dept_total,
                ROUND(COUNT(DISTINCT t.employee_id) / COUNT(DISTINCT e.employee_id) * 100, 2)
                    AS dept_turnover_pct
            FROM employees e
            LEFT JOIN terminations t ON e.employee_id = t.employee_id
            GROUP BY e.dept
        ),
        risk_signals AS (
            SELECT
                e.employee_id,
                e.dept,
                e.hire_date,
                e.salary,
                e.level,
                e.location,
                d.name AS dept_name,
                d.division,
                lr.latest_rating,
                lr.latest_goals_met,
                lr.latest_period,
                lc.last_comp_date,
                lc.days_since_last_change,
                COALESCE(pc.num_promotions, 0) AS num_promotions,
                dt.dept_turnover_pct,
                DATEDIFF(CURRENT_DATE(), e.hire_date) AS tenure_days,
                ROUND(DATEDIFF(CURRENT_DATE(), e.hire_date) / 365.25, 2) AS tenure_years,
                -- Individual risk signals (0-20 points each, max 100)
                CASE WHEN lr.latest_rating <= 2 THEN 20
                     WHEN lr.latest_rating = 3 THEN 10
                     ELSE 0 END AS rating_risk,
                CASE WHEN lr.latest_goals_met < 0.5 THEN 20
                     WHEN lr.latest_goals_met < 0.7 THEN 10
                     ELSE 0 END AS goals_risk,
                CASE WHEN lc.days_since_last_change > 730 THEN 20
                     WHEN lc.days_since_last_change > 365 THEN 10
                     ELSE 0 END AS comp_stagnation_risk,
                CASE WHEN COALESCE(pc.num_promotions, 0) = 0
                          AND DATEDIFF(CURRENT_DATE(), e.hire_date) > 1095 THEN 20
                     WHEN COALESCE(pc.num_promotions, 0) = 0
                          AND DATEDIFF(CURRENT_DATE(), e.hire_date) > 730 THEN 10
                     ELSE 0 END AS promotion_stagnation_risk,
                CASE WHEN dt.dept_turnover_pct > 30 THEN 20
                     WHEN dt.dept_turnover_pct > 20 THEN 10
                     ELSE 0 END AS dept_turnover_risk
            FROM employees e
            LEFT JOIN departments d ON e.dept = d.dept_id
            LEFT JOIN latest_review lr ON e.employee_id = lr.employee_id
            LEFT JOIN latest_comp lc ON e.employee_id = lc.employee_id
            LEFT JOIN promotion_count pc ON e.employee_id = pc.employee_id
            LEFT JOIN dept_turnover dt ON e.dept = dt.dept
            LEFT JOIN terminations t ON e.employee_id = t.employee_id
            WHERE t.employee_id IS NULL  -- Only active employees
        )
        SELECT
            employee_id,
            dept,
            dept_name,
            division,
            hire_date,
            salary,
            level,
            location,
            tenure_days,
            tenure_years,
            latest_rating,
            latest_goals_met,
            latest_period,
            last_comp_date,
            days_since_last_change,
            num_promotions,
            dept_turnover_pct,
            rating_risk,
            goals_risk,
            comp_stagnation_risk,
            promotion_stagnation_risk,
            dept_turnover_risk,
            (rating_risk + goals_risk + comp_stagnation_risk
             + promotion_stagnation_risk + dept_turnover_risk) AS attrition_risk_score,
            CASE
                WHEN (rating_risk + goals_risk + comp_stagnation_risk
                      + promotion_stagnation_risk + dept_turnover_risk) >= 60 THEN 'Critical'
                WHEN (rating_risk + goals_risk + comp_stagnation_risk
                      + promotion_stagnation_risk + dept_turnover_risk) >= 40 THEN 'High'
                WHEN (rating_risk + goals_risk + comp_stagnation_risk
                      + promotion_stagnation_risk + dept_turnover_risk) >= 20 THEN 'Medium'
                ELSE 'Low'
            END AS risk_category
        FROM risk_signals
    """)

    assert_row_count(df, min_rows=1, label="silver_attrition_risk")
    output_path = str(SILVER_DIR / "attrition_risk")
    df.write.mode("overwrite").partitionBy("risk_category").parquet(output_path)
    logger.info("Wrote %d rows to silver.attrition_risk", df.count())
    return df


# ---------------------------------------------------------------------------
# Silver table: compensation_bands
# ---------------------------------------------------------------------------

def build_compensation_bands(spark: SparkSession) -> DataFrame:
    """Build compensation band analysis with ratio calculations.

    Computes compa-ratio (salary vs. level median), salary percentiles,
    and band positioning within department and level.
    """
    df = spark.sql("""
        WITH level_stats AS (
            SELECT
                level,
                PERCENTILE_APPROX(salary, 0.50) AS level_median_salary,
                PERCENTILE_APPROX(salary, 0.25) AS level_p25_salary,
                PERCENTILE_APPROX(salary, 0.75) AS level_p75_salary,
                AVG(salary) AS level_avg_salary,
                MIN(salary) AS level_min_salary,
                MAX(salary) AS level_max_salary,
                COUNT(*) AS level_headcount
            FROM employees
            GROUP BY level
        ),
        dept_level_stats AS (
            SELECT
                e.dept,
                e.level,
                PERCENTILE_APPROX(e.salary, 0.50) AS dept_level_median,
                AVG(e.salary) AS dept_level_avg,
                COUNT(*) AS dept_level_headcount
            FROM employees e
            GROUP BY e.dept, e.level
        ),
        employee_bands AS (
            SELECT
                e.employee_id,
                e.dept,
                d.name AS dept_name,
                d.division,
                e.level,
                e.salary,
                e.hire_date,
                ls.level_median_salary,
                ls.level_p25_salary,
                ls.level_p75_salary,
                ls.level_avg_salary,
                ls.level_min_salary,
                ls.level_max_salary,
                ls.level_headcount,
                dls.dept_level_median,
                dls.dept_level_avg,
                dls.dept_level_headcount,
                ROUND(e.salary / ls.level_median_salary, 4) AS compa_ratio,
                ROUND(e.salary / dls.dept_level_median, 4) AS dept_compa_ratio,
                ROUND(
                    (e.salary - ls.level_min_salary)
                    / NULLIF(ls.level_max_salary - ls.level_min_salary, 0),
                    4
                ) AS range_penetration,
                RANK() OVER (
                    PARTITION BY e.level
                    ORDER BY e.salary DESC
                ) AS salary_rank_in_level,
                RANK() OVER (
                    PARTITION BY e.dept, e.level
                    ORDER BY e.salary DESC
                ) AS salary_rank_in_dept_level
            FROM employees e
            JOIN departments d ON e.dept = d.dept_id
            JOIN level_stats ls ON e.level = ls.level
            JOIN dept_level_stats dls ON e.dept = dls.dept AND e.level = dls.level
        )
        SELECT
            employee_id,
            dept,
            dept_name,
            division,
            level,
            salary,
            hire_date,
            level_median_salary,
            level_p25_salary,
            level_p75_salary,
            level_avg_salary,
            level_min_salary,
            level_max_salary,
            level_headcount,
            dept_level_median,
            dept_level_avg,
            dept_level_headcount,
            compa_ratio,
            dept_compa_ratio,
            range_penetration,
            salary_rank_in_level,
            salary_rank_in_dept_level,
            CASE
                WHEN compa_ratio < 0.85 THEN 'Below Band'
                WHEN compa_ratio <= 1.15 THEN 'Within Band'
                ELSE 'Above Band'
            END AS band_position
        FROM employee_bands
    """)

    assert_row_count(df, min_rows=1, label="silver_compensation_bands")
    output_path = str(SILVER_DIR / "compensation_bands")
    df.write.mode("overwrite").partitionBy("level").parquet(output_path)
    logger.info("Wrote %d rows to silver.compensation_bands", df.count())
    return df


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def _register_table(spark: SparkSession, df: DataFrame, table_name: str) -> None:
    """Register a DataFrame as a persistent Hive table for Thrift Server access.

    Args:
        spark: Active SparkSession.
        df: DataFrame to register.
        table_name: Fully qualified table name (e.g., silver.employee_tenure).
    """
    schema, name = table_name.split(".", 1)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")
    df.write.mode("overwrite").saveAsTable(table_name)
    logger.info("Registered Hive table: %s", table_name)


def run_silver_enrichment() -> None:
    """Execute full silver enrichment pipeline."""
    spark = get_spark_session("SilverEnrichment")

    logger.info("Starting silver enrichment from %s", BRONZE_DIR)

    load_bronze_tables(spark)

    tenure_df = build_employee_tenure(spark)
    comp_hist_df = build_compensation_history(spark)
    perf_df = build_performance_summary(spark)
    risk_df = build_attrition_risk(spark)
    bands_df = build_compensation_bands(spark)

    # Register silver tables in Hive metastore for Thrift Server / dbt access
    _register_table(spark, tenure_df, "silver.employee_tenure")
    _register_table(spark, comp_hist_df, "silver.compensation_history")
    _register_table(spark, perf_df, "silver.performance_summary")
    _register_table(spark, risk_df, "silver.attrition_risk")
    _register_table(spark, bands_df, "silver.compensation_bands")

    logger.info("Silver enrichment complete. Output: %s", SILVER_DIR)


if __name__ == "__main__":
    run_silver_enrichment()
