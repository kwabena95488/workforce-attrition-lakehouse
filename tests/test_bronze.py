"""Tests for bronze layer ingestion logic.

Uses small in-memory fixture data to validate schema enforcement,
null handling, deduplication, and type casting.
"""

from __future__ import annotations

import os
import shutil
import tempfile
from datetime import date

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

from spark_jobs.bronze_ingestion import (
    COMPENSATION_CHANGES_SCHEMA,
    DEPARTMENTS_SCHEMA,
    EMPLOYEES_SCHEMA,
    PERFORMANCE_REVIEWS_SCHEMA,
    TERMINATIONS_SCHEMA,
    read_csv_with_schema,
)
from spark_jobs.utils.data_quality import (
    assert_row_count,
    check_duplicates,
    check_nulls,
    validate_schema,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _write_test_csv(path: str, header: str, rows: list[str]) -> str:
    """Write a small CSV file for testing and return the file path."""
    filepath = os.path.join(path, "test.csv")
    with open(filepath, "w") as f:
        f.write(header + "\n")
        for row in rows:
            f.write(row + "\n")
    return filepath


# ---------------------------------------------------------------------------
# Schema enforcement tests
# ---------------------------------------------------------------------------

class TestSchemaEnforcement:
    """Tests for schema validation and type casting."""

    def test_employees_schema_has_correct_fields(self) -> None:
        field_names = [f.name for f in EMPLOYEES_SCHEMA.fields]
        assert field_names == [
            "employee_id", "dept", "hire_date", "salary",
            "level", "location", "manager_id",
        ]

    def test_employees_schema_types(self) -> None:
        type_map = {f.name: type(f.dataType) for f in EMPLOYEES_SCHEMA.fields}
        assert type_map["employee_id"] == IntegerType
        assert type_map["hire_date"] == DateType
        assert type_map["salary"] == IntegerType
        assert type_map["level"] == StringType

    def test_departments_schema_has_correct_fields(self) -> None:
        field_names = [f.name for f in DEPARTMENTS_SCHEMA.fields]
        assert field_names == [
            "dept_id", "name", "cost_center", "division", "budget",
        ]

    def test_departments_budget_is_long(self) -> None:
        budget_field = [f for f in DEPARTMENTS_SCHEMA.fields if f.name == "budget"][0]
        assert isinstance(budget_field.dataType, LongType)

    def test_performance_reviews_schema(self) -> None:
        field_names = [f.name for f in PERFORMANCE_REVIEWS_SCHEMA.fields]
        assert "goals_met" in field_names
        goals_field = [f for f in PERFORMANCE_REVIEWS_SCHEMA.fields if f.name == "goals_met"][0]
        assert isinstance(goals_field.dataType, DoubleType)

    def test_terminations_voluntary_is_boolean(self) -> None:
        vol_field = [f for f in TERMINATIONS_SCHEMA.fields if f.name == "voluntary"][0]
        assert isinstance(vol_field.dataType, BooleanType)


# ---------------------------------------------------------------------------
# CSV read and type casting tests
# ---------------------------------------------------------------------------

class TestReadCsvWithSchema:
    """Tests for the read_csv_with_schema helper."""

    def test_casts_columns_to_target_types(self, spark: SparkSession, tmp_dir: str) -> None:
        csv_path = _write_test_csv(
            tmp_dir,
            "employee_id,dept,hire_date,salary,level,location,manager_id",
            [
                "1,10,2020-01-15,85000,IC2,Remote,5",
                "2,20,2021-06-01,95000,IC3,Austin,5",
            ],
        )
        df = read_csv_with_schema(spark, csv_path, EMPLOYEES_SCHEMA, ["employee_id"])

        assert df.schema["employee_id"].dataType == IntegerType()
        assert df.schema["salary"].dataType == IntegerType()
        assert df.schema["hire_date"].dataType == DateType()
        assert df.count() == 2

    def test_handles_empty_manager_id_as_null(self, spark: SparkSession, tmp_dir: str) -> None:
        csv_path = _write_test_csv(
            tmp_dir,
            "employee_id,dept,hire_date,salary,level,location,manager_id",
            [
                "1,10,2020-01-15,85000,IC1,Remote,",
            ],
        )
        df = read_csv_with_schema(spark, csv_path, EMPLOYEES_SCHEMA, ["employee_id"])

        row = df.first()
        assert row["manager_id"] is None

    def test_casts_dates_correctly(self, spark: SparkSession, tmp_dir: str) -> None:
        csv_path = _write_test_csv(
            tmp_dir,
            "employee_id,dept,hire_date,salary,level,location,manager_id",
            ["1,10,2023-03-15,70000,IC1,Boston,2"],
        )
        df = read_csv_with_schema(spark, csv_path, EMPLOYEES_SCHEMA, ["employee_id"])

        row = df.first()
        assert row["hire_date"] == date(2023, 3, 15)


# ---------------------------------------------------------------------------
# Null handling tests
# ---------------------------------------------------------------------------

class TestNullHandling:
    """Tests for null detection and primary key null filtering."""

    def test_drops_rows_with_null_primary_key(self, spark: SparkSession, tmp_dir: str) -> None:
        csv_path = _write_test_csv(
            tmp_dir,
            "employee_id,dept,hire_date,salary,level,location,manager_id",
            [
                "1,10,2020-01-15,85000,IC2,Remote,5",
                ",20,2021-06-01,95000,IC3,Austin,5",  # null employee_id
            ],
        )
        df = read_csv_with_schema(spark, csv_path, EMPLOYEES_SCHEMA, ["employee_id"])
        assert df.count() == 1
        assert df.first()["employee_id"] == 1

    def test_check_nulls_reports_correctly(self, spark: SparkSession) -> None:
        data = [
            (1, "A", 100),
            (2, None, 200),
            (3, "C", None),
        ]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        result = check_nulls(df, ["name", "value"])
        assert result["name"] == 1
        assert result["value"] == 1

    def test_check_nulls_all_columns(self, spark: SparkSession) -> None:
        data = [(1, None), (None, "B")]
        df = spark.createDataFrame(data, ["id", "name"])
        result = check_nulls(df)
        assert result["id"] == 1
        assert result["name"] == 1


# ---------------------------------------------------------------------------
# Deduplication tests
# ---------------------------------------------------------------------------

class TestDeduplication:
    """Tests for duplicate detection and removal."""

    def test_removes_exact_duplicates(self, spark: SparkSession, tmp_dir: str) -> None:
        csv_path = _write_test_csv(
            tmp_dir,
            "dept_id,name,cost_center,division,budget",
            [
                "1,Engineering,CC-0001,Engineering,5000000",
                "1,Engineering,CC-0001,Engineering,5000000",  # exact dup
                "2,Sales,CC-0002,Sales,3000000",
            ],
        )
        df = read_csv_with_schema(spark, csv_path, DEPARTMENTS_SCHEMA, ["dept_id"])
        assert df.count() == 2

    def test_keeps_first_on_pk_collision(self, spark: SparkSession, tmp_dir: str) -> None:
        csv_path = _write_test_csv(
            tmp_dir,
            "dept_id,name,cost_center,division,budget",
            [
                "1,Engineering,CC-0001,Engineering,5000000",
                "1,Marketing,CC-0002,Marketing,3000000",  # same dept_id
            ],
        )
        df = read_csv_with_schema(spark, csv_path, DEPARTMENTS_SCHEMA, ["dept_id"])
        assert df.count() == 1

    def test_check_duplicates_counts_correctly(self, spark: SparkSession) -> None:
        data = [(1, "A"), (1, "B"), (2, "C"), (2, "D"), (3, "E")]
        df = spark.createDataFrame(data, ["id", "val"])
        dupes = check_duplicates(df, ["id"])
        assert dupes == 2  # 5 total - 3 distinct = 2

    def test_no_duplicates_returns_zero(self, spark: SparkSession) -> None:
        data = [(1, "A"), (2, "B"), (3, "C")]
        df = spark.createDataFrame(data, ["id", "val"])
        assert check_duplicates(df, ["id"]) == 0


# ---------------------------------------------------------------------------
# Schema validation tests
# ---------------------------------------------------------------------------

class TestValidateSchema:
    """Tests for the validate_schema helper."""

    def test_valid_schema_returns_no_errors(self, spark: SparkSession) -> None:
        schema = StructType([
            StructField("id", IntegerType()),
            StructField("name", StringType()),
        ])
        df = spark.createDataFrame([(1, "A")], schema)
        errors = validate_schema(df, schema)
        assert errors == []

    def test_missing_column_detected(self, spark: SparkSession) -> None:
        actual_schema = StructType([StructField("id", IntegerType())])
        expected_schema = StructType([
            StructField("id", IntegerType()),
            StructField("name", StringType()),
        ])
        df = spark.createDataFrame([(1,)], actual_schema)
        errors = validate_schema(df, expected_schema)
        assert any("Missing column: name" in e for e in errors)

    def test_type_mismatch_detected(self, spark: SparkSession) -> None:
        actual_schema = StructType([StructField("id", StringType())])
        expected_schema = StructType([StructField("id", IntegerType())])
        df = spark.createDataFrame([("1",)], actual_schema)
        errors = validate_schema(df, expected_schema)
        assert any("Type mismatch" in e for e in errors)

    def test_extra_columns_reported(self, spark: SparkSession) -> None:
        actual_schema = StructType([
            StructField("id", IntegerType()),
            StructField("extra", StringType()),
        ])
        expected_schema = StructType([StructField("id", IntegerType())])
        df = spark.createDataFrame([(1, "x")], actual_schema)
        errors = validate_schema(df, expected_schema)
        assert any("Unexpected columns" in e for e in errors)


# ---------------------------------------------------------------------------
# Row count assertion tests
# ---------------------------------------------------------------------------

class TestAssertRowCount:
    """Tests for the assert_row_count helper."""

    def test_passes_when_within_bounds(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1,), (2,), (3,)], ["id"])
        assert_row_count(df, min_rows=1, max_rows=10, label="test")

    def test_fails_when_below_minimum(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([], StructType([StructField("id", IntegerType())]))
        with pytest.raises(ValueError, match="expected >= 1 rows"):
            assert_row_count(df, min_rows=1, label="test")

    def test_fails_when_above_maximum(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1,), (2,), (3,)], ["id"])
        with pytest.raises(ValueError, match="expected <= 2 rows"):
            assert_row_count(df, min_rows=1, max_rows=2, label="test")


# ---------------------------------------------------------------------------
# Integration test: compensation changes
# ---------------------------------------------------------------------------

class TestCompensationBronze:
    """Integration test for compensation changes ingestion."""

    def test_compensation_schema_enforcement(self, spark: SparkSession, tmp_dir: str) -> None:
        csv_path = _write_test_csv(
            tmp_dir,
            "change_id,employee_id,effective_date,old_salary,new_salary,reason",
            [
                "1,100,2023-01-15,80000,85000,Annual Merit",
                "2,200,2023-06-01,90000,95000,Promotion",
            ],
        )
        df = read_csv_with_schema(
            spark, csv_path, COMPENSATION_CHANGES_SCHEMA, ["change_id"],
        )
        assert df.count() == 2
        assert df.schema["old_salary"].dataType == IntegerType()
        assert df.schema["effective_date"].dataType == DateType()


# ---------------------------------------------------------------------------
# Integration test: terminations
# ---------------------------------------------------------------------------

class TestTerminationsBronze:
    """Integration test for terminations ingestion."""

    def test_terminations_boolean_cast(self, spark: SparkSession, tmp_dir: str) -> None:
        csv_path = _write_test_csv(
            tmp_dir,
            "term_id,employee_id,term_date,reason,voluntary",
            [
                "1,100,2023-06-15,Resignation,True",
                "2,200,2023-09-01,Layoff,False",
            ],
        )
        df = read_csv_with_schema(
            spark, csv_path, TERMINATIONS_SCHEMA, ["term_id"],
        )
        assert df.count() == 2
        assert df.schema["voluntary"].dataType == BooleanType()

        rows = {r["term_id"]: r for r in df.collect()}
        assert rows[1]["voluntary"] is True
        assert rows[2]["voluntary"] is False
