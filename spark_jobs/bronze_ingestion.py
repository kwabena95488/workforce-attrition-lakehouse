"""Bronze layer ingestion: CSV sources to typed, deduplicated Parquet.

Reads all five HR datasets from data/raw/, enforces schemas with explicit
type casting, handles nulls and duplicates, and writes partitioned Parquet
files to data/lake/bronze/.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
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

from spark_jobs.utils.spark_session import get_spark_session
from spark_jobs.utils.data_quality import (
    assert_row_count,
    check_duplicates,
    check_nulls,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
BRONZE_DIR = PROJECT_ROOT / "data" / "lake" / "bronze"

# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

EMPLOYEES_SCHEMA = StructType([
    StructField("employee_id", IntegerType(), nullable=False),
    StructField("dept", IntegerType(), nullable=False),
    StructField("hire_date", DateType(), nullable=False),
    StructField("salary", IntegerType(), nullable=False),
    StructField("level", StringType(), nullable=False),
    StructField("location", StringType(), nullable=True),
    StructField("manager_id", IntegerType(), nullable=True),
])

PERFORMANCE_REVIEWS_SCHEMA = StructType([
    StructField("review_id", IntegerType(), nullable=False),
    StructField("employee_id", IntegerType(), nullable=False),
    StructField("period", StringType(), nullable=False),
    StructField("rating", IntegerType(), nullable=False),
    StructField("goals_met", DoubleType(), nullable=True),
    StructField("reviewer_id", IntegerType(), nullable=False),
])

DEPARTMENTS_SCHEMA = StructType([
    StructField("dept_id", IntegerType(), nullable=False),
    StructField("name", StringType(), nullable=False),
    StructField("cost_center", StringType(), nullable=False),
    StructField("division", StringType(), nullable=False),
    StructField("budget", LongType(), nullable=False),
])

COMPENSATION_CHANGES_SCHEMA = StructType([
    StructField("change_id", IntegerType(), nullable=False),
    StructField("employee_id", IntegerType(), nullable=False),
    StructField("effective_date", DateType(), nullable=False),
    StructField("old_salary", IntegerType(), nullable=False),
    StructField("new_salary", IntegerType(), nullable=False),
    StructField("reason", StringType(), nullable=False),
])

TERMINATIONS_SCHEMA = StructType([
    StructField("term_id", IntegerType(), nullable=False),
    StructField("employee_id", IntegerType(), nullable=False),
    StructField("term_date", DateType(), nullable=False),
    StructField("reason", StringType(), nullable=False),
    StructField("voluntary", BooleanType(), nullable=False),
])


# ---------------------------------------------------------------------------
# Ingestion helpers
# ---------------------------------------------------------------------------

def read_csv_with_schema(
    spark: SparkSession,
    path: str,
    schema: StructType,
    primary_key: list[str],
) -> DataFrame:
    """Read a CSV file, enforce schema, handle nulls, and deduplicate.

    Args:
        spark: Active SparkSession.
        path: Path to the CSV file.
        schema: Expected StructType for schema enforcement.
        primary_key: Columns used for deduplication.

    Returns:
        Cleaned and typed DataFrame.
    """
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(path)
    )

    # Cast columns to target types
    for field in schema.fields:
        if field.name in df.columns:
            df = df.withColumn(field.name, F.col(field.name).cast(field.dataType))

    # Drop rows where primary key columns are null
    for pk in primary_key:
        df = df.filter(F.col(pk).isNotNull())

    # Deduplicate on primary key
    df = df.dropDuplicates(primary_key)

    return df


def ingest_employees(spark: SparkSession) -> DataFrame:
    """Ingest employees CSV into bronze layer."""
    path = str(RAW_DIR / "employees.csv")
    df = read_csv_with_schema(spark, path, EMPLOYEES_SCHEMA, ["employee_id"])

    null_report = check_nulls(df, ["employee_id", "dept", "hire_date", "salary"])
    logger.info("Employees null report: %s", null_report)
    dupes = check_duplicates(df, ["employee_id"])
    logger.info("Employees duplicate count after dedup: %d", dupes)
    assert_row_count(df, min_rows=1, label="employees")

    output_path = str(BRONZE_DIR / "employees")
    df.write.mode("overwrite").partitionBy("dept").parquet(output_path)
    logger.info("Wrote %d employee records to %s", df.count(), output_path)
    return df


def ingest_performance_reviews(spark: SparkSession) -> DataFrame:
    """Ingest performance reviews CSV into bronze layer."""
    path = str(RAW_DIR / "performance_reviews.csv")
    df = read_csv_with_schema(spark, path, PERFORMANCE_REVIEWS_SCHEMA, ["review_id"])

    null_report = check_nulls(df, ["review_id", "employee_id", "rating"])
    logger.info("Performance reviews null report: %s", null_report)
    assert_row_count(df, min_rows=1, label="performance_reviews")

    output_path = str(BRONZE_DIR / "performance_reviews")
    df.write.mode("overwrite").partitionBy("period").parquet(output_path)
    logger.info("Wrote %d review records to %s", df.count(), output_path)
    return df


def ingest_departments(spark: SparkSession) -> DataFrame:
    """Ingest departments CSV into bronze layer."""
    path = str(RAW_DIR / "departments.csv")
    df = read_csv_with_schema(spark, path, DEPARTMENTS_SCHEMA, ["dept_id"])

    null_report = check_nulls(df, ["dept_id", "name"])
    logger.info("Departments null report: %s", null_report)
    assert_row_count(df, min_rows=1, label="departments")

    output_path = str(BRONZE_DIR / "departments")
    df.write.mode("overwrite").parquet(output_path)
    logger.info("Wrote %d department records to %s", df.count(), output_path)
    return df


def ingest_compensation_changes(spark: SparkSession) -> DataFrame:
    """Ingest compensation changes CSV into bronze layer."""
    path = str(RAW_DIR / "compensation_changes.csv")
    df = read_csv_with_schema(spark, path, COMPENSATION_CHANGES_SCHEMA, ["change_id"])

    null_report = check_nulls(df, ["change_id", "employee_id", "effective_date"])
    logger.info("Compensation changes null report: %s", null_report)
    assert_row_count(df, min_rows=1, label="compensation_changes")

    output_path = str(BRONZE_DIR / "compensation_changes")
    df.write.mode("overwrite").partitionBy("reason").parquet(output_path)
    logger.info("Wrote %d compensation records to %s", df.count(), output_path)
    return df


def ingest_terminations(spark: SparkSession) -> DataFrame:
    """Ingest terminations CSV into bronze layer."""
    path = str(RAW_DIR / "terminations.csv")
    df = read_csv_with_schema(spark, path, TERMINATIONS_SCHEMA, ["term_id"])

    null_report = check_nulls(df, ["term_id", "employee_id", "term_date"])
    logger.info("Terminations null report: %s", null_report)
    assert_row_count(df, min_rows=1, label="terminations")

    output_path = str(BRONZE_DIR / "terminations")
    df.write.mode("overwrite").parquet(output_path)
    logger.info("Wrote %d termination records to %s", df.count(), output_path)
    return df


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run_bronze_ingestion() -> None:
    """Execute full bronze ingestion pipeline."""
    spark = get_spark_session("BronzeIngestion")

    logger.info("Starting bronze ingestion from %s", RAW_DIR)

    ingest_employees(spark)
    ingest_performance_reviews(spark)
    dept_df = ingest_departments(spark)
    ingest_compensation_changes(spark)
    ingest_terminations(spark)

    # Register bronze departments in Hive metastore for dbt access
    spark.sql("CREATE DATABASE IF NOT EXISTS bronze")
    dept_df.write.mode("overwrite").saveAsTable("bronze.departments")
    logger.info("Registered Hive table: bronze.departments")

    logger.info("Bronze ingestion complete. Output: %s", BRONZE_DIR)


if __name__ == "__main__":
    run_bronze_ingestion()
