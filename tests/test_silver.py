"""Tests for silver layer enrichment logic.

Uses small in-memory fixture data to validate window functions,
cross-dataset joins, attrition risk scoring, and compensation bands.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from spark_jobs.silver_enrichment import (
    build_attrition_risk,
    build_compensation_bands,
    build_compensation_history,
    build_employee_tenure,
    build_performance_summary,
)


# ---------------------------------------------------------------------------
# Fixtures: create small bronze-like temp views
# ---------------------------------------------------------------------------

@pytest.fixture()
def silver_views(spark: SparkSession):
    """Register small temp views simulating bronze tables for silver tests."""

    employees_data = [
        (1, 1, date(2018, 1, 15), 85000, "IC2", "Remote", 10),
        (2, 1, date(2020, 6, 1), 95000, "IC3", "Austin", 10),
        (3, 2, date(2015, 3, 20), 120000, "Senior", "Boston", 10),
        (4, 2, date(2022, 9, 10), 70000, "IC1", "Denver", 10),
        (5, 1, date(2019, 11, 5), 110000, "IC4", "Seattle", 10),
        (10, 1, date(2014, 5, 1), 150000, "Manager", "New York", None),
    ]
    employees_schema = StructType([
        StructField("employee_id", IntegerType()),
        StructField("dept", IntegerType()),
        StructField("hire_date", DateType()),
        StructField("salary", IntegerType()),
        StructField("level", StringType()),
        StructField("location", StringType()),
        StructField("manager_id", IntegerType()),
    ])
    spark.createDataFrame(employees_data, employees_schema).createOrReplaceTempView("employees")

    departments_data = [
        (1, "Engineering", "CC-0001", "Engineering", 5000000),
        (2, "Sales", "CC-0002", "Sales", 3000000),
    ]
    departments_schema = StructType([
        StructField("dept_id", IntegerType()),
        StructField("name", StringType()),
        StructField("cost_center", StringType()),
        StructField("division", StringType()),
        StructField("budget", LongType()),
    ])
    spark.createDataFrame(departments_data, departments_schema).createOrReplaceTempView("departments")

    reviews_data = [
        (1, 1, "2023-H1", 4, 0.85, 2),
        (2, 1, "2023-H2", 3, 0.70, 2),
        (3, 1, "2024-H1", 2, 0.50, 2),
        (4, 2, "2023-H1", 5, 0.95, 3),
        (5, 2, "2024-H1", 4, 0.80, 3),
        (6, 3, "2023-H1", 3, 0.60, 1),
        (7, 3, "2024-H1", 2, 0.40, 1),
        (8, 4, "2024-H1", 5, 0.90, 10),
        (9, 5, "2023-H1", 4, 0.75, 10),
        (10, 5, "2024-H1", 4, 0.80, 10),
        (11, 10, "2024-H1", 4, 0.85, 3),
    ]
    reviews_schema = StructType([
        StructField("review_id", IntegerType()),
        StructField("employee_id", IntegerType()),
        StructField("period", StringType()),
        StructField("rating", IntegerType()),
        StructField("goals_met", DoubleType()),
        StructField("reviewer_id", IntegerType()),
    ])
    spark.createDataFrame(reviews_data, reviews_schema).createOrReplaceTempView("performance_reviews")

    comp_data = [
        (1, 1, date(2019, 6, 1), 80000, 85000, "Annual Merit"),
        (2, 1, date(2020, 6, 1), 85000, 90000, "Promotion"),
        (3, 1, date(2021, 6, 1), 90000, 95000, "Annual Merit"),
        (4, 2, date(2021, 3, 1), 90000, 95000, "Annual Merit"),
        (5, 3, date(2018, 1, 1), 100000, 110000, "Promotion"),
        (6, 3, date(2020, 1, 1), 110000, 120000, "Market Adjustment"),
        (7, 5, date(2021, 1, 1), 100000, 110000, "Annual Merit"),
    ]
    comp_schema = StructType([
        StructField("change_id", IntegerType()),
        StructField("employee_id", IntegerType()),
        StructField("effective_date", DateType()),
        StructField("old_salary", IntegerType()),
        StructField("new_salary", IntegerType()),
        StructField("reason", StringType()),
    ])
    spark.createDataFrame(comp_data, comp_schema).createOrReplaceTempView("compensation_changes")

    term_data = [
        (1, 3, date(2024, 1, 15), "Resignation", True),
    ]
    term_schema = StructType([
        StructField("term_id", IntegerType()),
        StructField("employee_id", IntegerType()),
        StructField("term_date", DateType()),
        StructField("reason", StringType()),
        StructField("voluntary", BooleanType()),
    ])
    spark.createDataFrame(term_data, term_schema).createOrReplaceTempView("terminations")


# ---------------------------------------------------------------------------
# Employee tenure tests
# ---------------------------------------------------------------------------

class TestEmployeeTenure:
    """Tests for employee tenure calculation and ranking."""

    def test_tenure_table_has_expected_columns(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_employee_tenure(spark)
        expected_cols = {
            "employee_id", "dept", "dept_name", "division", "hire_date",
            "salary", "level", "location", "manager_id", "term_date",
            "term_reason", "term_voluntary", "tenure_days", "tenure_years",
            "employment_status", "tenure_rank_in_dept", "tenure_row_in_dept",
        }
        assert set(df.columns) == expected_cols

    def test_terminated_employee_has_correct_status(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_employee_tenure(spark)
        terminated = df.filter(F.col("employee_id") == 3).first()
        assert terminated["employment_status"] == "Terminated"
        assert terminated["term_date"] == date(2024, 1, 15)

    def test_active_employee_has_correct_status(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_employee_tenure(spark)
        active = df.filter(F.col("employee_id") == 1).first()
        assert active["employment_status"] == "Active"
        assert active["term_date"] is None

    def test_tenure_days_positive(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_employee_tenure(spark)
        assert df.filter(F.col("tenure_days") <= 0).count() == 0

    def test_rank_within_dept(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_employee_tenure(spark)
        dept1 = df.filter(F.col("dept") == 1).orderBy("tenure_rank_in_dept").collect()
        # Ranks should start at 1
        assert dept1[0]["tenure_rank_in_dept"] == 1


# ---------------------------------------------------------------------------
# Compensation history tests
# ---------------------------------------------------------------------------

class TestCompensationHistory:
    """Tests for compensation history with LAG/LEAD window functions."""

    def test_change_sequence_ordering(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_compensation_history(spark)
        emp1_changes = (
            df.filter(F.col("employee_id") == 1)
            .orderBy("change_sequence")
            .collect()
        )
        assert len(emp1_changes) == 3
        assert emp1_changes[0]["change_sequence"] == 1
        assert emp1_changes[1]["change_sequence"] == 2
        assert emp1_changes[2]["change_sequence"] == 3

    def test_lag_prev_salary(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_compensation_history(spark)
        emp1_changes = (
            df.filter(F.col("employee_id") == 1)
            .orderBy("change_sequence")
            .collect()
        )
        # First change should have no previous salary
        assert emp1_changes[0]["prev_salary"] is None
        # Second change prev_salary = first change new_salary
        assert emp1_changes[1]["prev_salary"] == 85000

    def test_lead_next_salary(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_compensation_history(spark)
        emp1_changes = (
            df.filter(F.col("employee_id") == 1)
            .orderBy("change_sequence")
            .collect()
        )
        # Last change should have no next salary
        assert emp1_changes[2]["next_salary"] is None
        # First change next_salary = second change new_salary
        assert emp1_changes[0]["next_salary"] == 90000

    def test_change_pct_calculated(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_compensation_history(spark)
        first = (
            df.filter((F.col("employee_id") == 1) & (F.col("change_sequence") == 1))
            .first()
        )
        # (85000 - 80000) / 80000 * 100 = 6.25
        assert first["change_pct"] == 6.25

    def test_days_between_changes(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_compensation_history(spark)
        emp1_seq2 = (
            df.filter((F.col("employee_id") == 1) & (F.col("change_sequence") == 2))
            .first()
        )
        # 2020-06-01 minus 2019-06-01 = 366 days (2020 is leap year)
        assert emp1_seq2["days_since_prev_change"] == 366


# ---------------------------------------------------------------------------
# Performance summary tests
# ---------------------------------------------------------------------------

class TestPerformanceSummary:
    """Tests for aggregated performance summary with rating trends."""

    def test_has_rating_delta(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_performance_summary(spark)
        # Employee 1 has reviews in 2023-H1 (4), 2023-H2 (3), 2024-H1 (2)
        emp1_2024 = (
            df.filter((F.col("employee_id") == 1) & (F.col("period") == "2024-H1"))
            .first()
        )
        # rating_delta = 2.0 - 3.0 = -1.0
        assert emp1_2024["rating_delta"] == -1.0

    def test_recency_rank(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_performance_summary(spark)
        # Most recent period for employee 1 should have recency_rank = 1
        emp1_latest = (
            df.filter((F.col("employee_id") == 1) & (F.col("recency_rank") == 1))
            .first()
        )
        assert emp1_latest["period"] == "2024-H1"

    def test_dept_rating_rank(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_performance_summary(spark)
        # dept_rating_rank should exist and be >= 1
        assert df.filter(F.col("dept_rating_rank") < 1).count() == 0

    def test_all_employees_represented(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_performance_summary(spark)
        employee_ids = {r["employee_id"] for r in df.select("employee_id").distinct().collect()}
        # All employees with reviews should be present
        assert {1, 2, 3, 4, 5, 10}.issubset(employee_ids)


# ---------------------------------------------------------------------------
# Attrition risk tests
# ---------------------------------------------------------------------------

class TestAttritionRisk:
    """Tests for attrition risk scoring with multiple signals."""

    def test_only_active_employees(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_attrition_risk(spark)
        employee_ids = {r["employee_id"] for r in df.select("employee_id").distinct().collect()}
        # Employee 3 was terminated, should not appear
        assert 3 not in employee_ids

    def test_risk_score_bounded(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_attrition_risk(spark)
        # Score is sum of 5 signals, each 0-20, so max 100
        max_score = df.agg(F.max("attrition_risk_score")).first()[0]
        min_score = df.agg(F.min("attrition_risk_score")).first()[0]
        assert max_score <= 100
        assert min_score >= 0

    def test_risk_category_assigned(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_attrition_risk(spark)
        categories = {r["risk_category"] for r in df.select("risk_category").distinct().collect()}
        valid_categories = {"Critical", "High", "Medium", "Low"}
        assert categories.issubset(valid_categories)

    def test_risk_signals_present(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_attrition_risk(spark)
        signal_cols = [
            "rating_risk", "goals_risk", "comp_stagnation_risk",
            "promotion_stagnation_risk", "dept_turnover_risk",
        ]
        for col in signal_cols:
            assert col in df.columns

    def test_low_rating_increases_risk(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_attrition_risk(spark)
        # Employee 1 has latest rating of 2 => rating_risk = 20
        emp1 = df.filter(F.col("employee_id") == 1).first()
        assert emp1["rating_risk"] == 20


# ---------------------------------------------------------------------------
# Compensation bands tests
# ---------------------------------------------------------------------------

class TestCompensationBands:
    """Tests for compensation band analysis with ratio calculations."""

    def test_compa_ratio_calculated(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_compensation_bands(spark)
        assert df.filter(F.col("compa_ratio").isNull()).count() == 0
        # Compa ratios should be positive
        assert df.filter(F.col("compa_ratio") <= 0).count() == 0

    def test_band_position_assigned(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_compensation_bands(spark)
        positions = {r["band_position"] for r in df.select("band_position").distinct().collect()}
        valid_positions = {"Below Band", "Within Band", "Above Band"}
        assert positions.issubset(valid_positions)

    def test_salary_rank_in_level(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_compensation_bands(spark)
        # Ranks should start at 1
        assert df.filter(F.col("salary_rank_in_level") < 1).count() == 0

    def test_level_stats_populated(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_compensation_bands(spark)
        stat_cols = ["level_median_salary", "level_p25_salary", "level_p75_salary",
                     "level_avg_salary", "level_min_salary", "level_max_salary"]
        for col in stat_cols:
            assert df.filter(F.col(col).isNull()).count() == 0

    def test_range_penetration_bounded(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_compensation_bands(spark)
        # Where range_penetration is not null, it should be between 0 and 1
        rp = df.filter(F.col("range_penetration").isNotNull())
        assert rp.filter(F.col("range_penetration") < 0).count() == 0
        assert rp.filter(F.col("range_penetration") > 1).count() == 0

    def test_all_employees_present(self, spark: SparkSession, silver_views, tmp_dir: str) -> None:
        import spark_jobs.silver_enrichment as se
        se.SILVER_DIR = Path(tmp_dir)

        df = build_compensation_bands(spark)
        assert df.count() == 6  # All 6 employees
