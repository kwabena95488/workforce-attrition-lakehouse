-- Register bronze and silver parquet tables in the Thrift Server metastore.
-- Run via: beeline -u jdbc:hive2://localhost:10000 -f /app/scripts/register_tables.sql
--
-- NOTE: The silver tables are written as partitioned Parquet (col=value dirs).
-- With Spark's default spark.sql.hive.manageFilesourcePartitions=true, a
-- datasource table created over partitioned data starts with no registered
-- partitions and reads zero rows until the partitions are recovered. Each
-- partitioned table therefore runs MSCK REPAIR TABLE after creation. The
-- non-partitioned bronze.departments table needs no repair.

CREATE DATABASE IF NOT EXISTS bronze;
CREATE DATABASE IF NOT EXISTS silver;

-- Bronze: departments (not partitioned)
DROP TABLE IF EXISTS bronze.departments;
CREATE TABLE bronze.departments
USING PARQUET
LOCATION '/app/data/lake/bronze/departments';

-- Silver: employee_tenure (partitioned by division)
DROP TABLE IF EXISTS silver.employee_tenure;
CREATE TABLE silver.employee_tenure
USING PARQUET
LOCATION '/app/data/lake/silver/employee_tenure';
MSCK REPAIR TABLE silver.employee_tenure;

-- Silver: compensation_history (partitioned by reason)
DROP TABLE IF EXISTS silver.compensation_history;
CREATE TABLE silver.compensation_history
USING PARQUET
LOCATION '/app/data/lake/silver/compensation_history';
MSCK REPAIR TABLE silver.compensation_history;

-- Silver: performance_summary (partitioned by period)
DROP TABLE IF EXISTS silver.performance_summary;
CREATE TABLE silver.performance_summary
USING PARQUET
LOCATION '/app/data/lake/silver/performance_summary';
MSCK REPAIR TABLE silver.performance_summary;

-- Silver: attrition_risk (partitioned by risk_category)
DROP TABLE IF EXISTS silver.attrition_risk;
CREATE TABLE silver.attrition_risk
USING PARQUET
LOCATION '/app/data/lake/silver/attrition_risk';
MSCK REPAIR TABLE silver.attrition_risk;

-- Silver: compensation_bands (partitioned by level)
DROP TABLE IF EXISTS silver.compensation_bands;
CREATE TABLE silver.compensation_bands
USING PARQUET
LOCATION '/app/data/lake/silver/compensation_bands';
MSCK REPAIR TABLE silver.compensation_bands;
