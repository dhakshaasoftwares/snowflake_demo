PY        ?= python
export C360_DATA_DIR ?= $(CURDIR)/data
export DBT_PROFILES_DIR := $(CURDIR)/dbt

.PHONY: setup run test ingest transform ml docs snowflake-load snowflake-build snowflake-run airflow-up clean

setup:            ## create venv-independent install (run inside your venv)
	$(PY) -m pip install -e ".[dev]"

run:              ## full local pipeline on DuckDB: generate -> ingest -> dbt build -> ML -> report
	$(PY) -m c360.pipeline clean
	$(PY) -m c360.pipeline all

test:             ## unit + pattern + end-to-end + governance tests
	$(PY) -m pytest

ingest:
	$(PY) -m c360.pipeline ingest
transform:
	$(PY) -m c360.pipeline transform
ml:
	$(PY) -m c360.pipeline ml

docs:             ## dbt docs site with lineage graph on http://localhost:8080
	cd dbt && dbt docs generate && dbt docs serve --port 8080

# ---- Snowflake trial (after running snowflake/00 and 01 in a worksheet) ----
snowflake-load:   ## PUT + COPY bronze parquet into DXP_DEV.BRONZE (role C360_LOADER)
	SNOWFLAKE_ROLE=C360_LOADER SNOWFLAKE_WAREHOUSE=C360_LOAD_WH $(PY) -m c360.snowflake_loader

snowflake-build:  ## dbt build on Snowflake (role C360_TRANSFORMER): tags, masking, row access, grants applied
	cd dbt && dbt build --target snowflake

snowflake-run: snowflake-load snowflake-build

airflow-up:       ## local Airflow 3 (needs Docker): http://localhost:8080
	docker compose -f orchestration/docker-compose.yml up --build

clean:
	$(PY) -m c360.pipeline clean
	rm -rf dbt/target dbt/logs
