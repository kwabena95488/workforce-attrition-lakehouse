"""Shared pytest fixtures for PySpark tests."""

from __future__ import annotations

import os
import shutil
import tempfile

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Create a SparkSession for the entire test session."""
    session = (
        SparkSession.builder
        .appName("WorkforceLakehouseTests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "1g")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture()
def tmp_dir() -> str:
    """Create a temporary directory for test output, cleaned up after test."""
    path = tempfile.mkdtemp(prefix="wl_test_")
    yield path
    shutil.rmtree(path, ignore_errors=True)
