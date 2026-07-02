"""Reusable data quality validation helpers for PySpark DataFrames."""

from __future__ import annotations

from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def check_nulls(df: DataFrame, columns: Optional[list[str]] = None) -> dict[str, int]:
    """Report null counts per column.

    Args:
        df: Input DataFrame to inspect.
        columns: Columns to check. Defaults to all columns.

    Returns:
        Dict mapping column name to null count.
    """
    cols = columns or df.columns
    null_counts: dict[str, int] = {}
    for col in cols:
        count = df.filter(F.col(col).isNull()).count()
        null_counts[col] = count
    return null_counts


def check_duplicates(df: DataFrame, subset: list[str]) -> int:
    """Count duplicate rows based on a subset of columns.

    Args:
        df: Input DataFrame.
        subset: Column names that define uniqueness.

    Returns:
        Number of duplicate rows (total rows minus distinct rows).
    """
    total = df.count()
    distinct = df.dropDuplicates(subset).count()
    return total - distinct


def validate_schema(
    df: DataFrame,
    expected_schema: StructType,
    check_types: bool = True,
) -> list[str]:
    """Validate that a DataFrame matches an expected schema.

    Args:
        df: DataFrame to validate.
        expected_schema: Expected StructType schema.
        check_types: If True, also validate data types match.

    Returns:
        List of error messages. Empty list means valid.
    """
    errors: list[str] = []
    actual_fields = {f.name: f.dataType for f in df.schema.fields}
    expected_fields = {f.name: f.dataType for f in expected_schema.fields}

    for name, dtype in expected_fields.items():
        if name not in actual_fields:
            errors.append(f"Missing column: {name}")
        elif check_types and actual_fields[name] != dtype:
            errors.append(
                f"Type mismatch for '{name}': "
                f"expected {dtype}, got {actual_fields[name]}"
            )

    extra = set(actual_fields) - set(expected_fields)
    if extra:
        errors.append(f"Unexpected columns: {sorted(extra)}")

    return errors


def assert_row_count(
    df: DataFrame,
    min_rows: int = 1,
    max_rows: Optional[int] = None,
    label: str = "DataFrame",
) -> None:
    """Assert that a DataFrame has a row count within expected bounds.

    Args:
        df: DataFrame to check.
        min_rows: Minimum expected rows (inclusive).
        max_rows: Maximum expected rows (inclusive). None = no upper bound.
        label: Descriptive label for error messages.

    Raises:
        ValueError: If row count is outside expected bounds.
    """
    count = df.count()
    if count < min_rows:
        raise ValueError(f"{label}: expected >= {min_rows} rows, got {count}")
    if max_rows is not None and count > max_rows:
        raise ValueError(f"{label}: expected <= {max_rows} rows, got {count}")
