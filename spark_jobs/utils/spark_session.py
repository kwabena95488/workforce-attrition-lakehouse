"""Spark session factory for local and Docker execution."""

from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "WorkforceLakehouse") -> SparkSession:
    """Create or retrieve a SparkSession with sensible defaults.

    Args:
        app_name: Application name shown in Spark UI.

    Returns:
        Configured SparkSession instance.
    """
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .config("spark.sql.catalogImplementation", "hive")
        .config(
            "javax.jdo.option.ConnectionURL",
            "jdbc:derby:/app/metastore/metastore_db;create=true",
        )
        .config(
            "javax.jdo.option.ConnectionDriverName",
            "org.apache.derby.jdbc.EmbeddedDriver",
        )
        .enableHiveSupport()
        .getOrCreate()
    )
