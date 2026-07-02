.PHONY: help up down generate bronze silver dbt-run dbt-test dbt-docs run-all test lint clean

# Overridable via environment or `make VAR=value`. Defaults assume the tools
# are on PATH; set PYTHON / JAVA_HOME to match your local install if not.
COMPOSE := docker compose
SPARK_SUBMIT := $(COMPOSE) exec -e PYTHONPATH=/app spark-master spark-submit
DBT ?= dbt
PYTHON ?= python3
JAVA_HOME ?= $(shell /usr/libexec/java_home 2>/dev/null)

help: ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ---------------------------------------------------------------------------
# Infrastructure
# ---------------------------------------------------------------------------

up: ## Start Spark cluster (master + worker + thrift)
	$(COMPOSE) up -d --build
	@echo "Waiting for Spark cluster to be healthy..."
	@until curl -sf http://localhost:8090 > /dev/null 2>&1; do sleep 2; done
	@echo "Spark cluster is ready."

down: ## Stop and remove all containers
	$(COMPOSE) down -v

# ---------------------------------------------------------------------------
# Data Generation
# ---------------------------------------------------------------------------

generate: ## Generate synthetic CSV datasets in data/raw/
	$(PYTHON) scripts/generate_data.py

# ---------------------------------------------------------------------------
# Pipeline Stages
# ---------------------------------------------------------------------------

bronze: ## Run Bronze ingestion (CSV -> Parquet)
	$(SPARK_SUBMIT) /app/spark_jobs/bronze_ingestion.py

silver: ## Run Silver enrichment (cleaned/enriched Parquet)
	$(SPARK_SUBMIT) /app/spark_jobs/silver_enrichment.py

register: ## Register bronze/silver tables in Thrift Server metastore
	$(COMPOSE) exec spark-thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -f /app/scripts/register_tables.sql

dbt-run: ## Run dbt models (Gold layer)
	cd dbt_workforce && $(DBT) run --profiles-dir .

dbt-test: ## Run dbt tests
	cd dbt_workforce && $(DBT) test --profiles-dir .

dbt-docs: ## Generate dbt documentation
	cd dbt_workforce && $(DBT) docs generate --profiles-dir .

# ---------------------------------------------------------------------------
# Composite Targets
# ---------------------------------------------------------------------------

run-all: up bronze silver register dbt-run ## Full pipeline: start cluster + bronze + silver + dbt
	@echo "Full pipeline complete."

test: ## Run pytest and dbt test (requires local Java 17 + PySpark)
	JAVA_HOME=$(JAVA_HOME) \
	PYSPARK_PYTHON=$(PYTHON) \
	PYSPARK_DRIVER_PYTHON=$(PYTHON) \
	PYTHONPATH=$(CURDIR) \
	$(PYTHON) -m pytest tests/ -v
	cd dbt_workforce && $(DBT) test --profiles-dir .

test-docker: ## Run the pytest suite inside the Spark container (no local Java needed)
	$(COMPOSE) exec -e PYTHONPATH=/app -e SPARK_LOCAL_IP=127.0.0.1 spark-master \
		python3 -m pytest /app/tests -v

lint: ## Run linting on Python code
	ruff check spark_jobs/ scripts/ tests/
	ruff format --check spark_jobs/ scripts/ tests/

clean: ## Remove generated lake data
	rm -rf data/lake/bronze/* data/lake/silver/* data/lake/gold/*
	@echo "Lake data cleaned."
