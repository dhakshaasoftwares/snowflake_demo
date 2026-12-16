PY        ?= python
export C360_DATA_DIR ?= $(CURDIR)/data
export DBT_PROFILES_DIR := $(CURDIR)/dbt

.PHONY: setup run test ingest transform ml docs snowflake-check snowflake-load snowflake-build snowflake-run airflow-up clean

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
# Auth: SF_TARGET=snowflake (key-pair) or SF_TARGET=snowflake_password (password OR access token / PAT).
# If your access token is restricted to one role, set SF_LOADER_ROLE and SF_TRANSFORM_ROLE to that role.
SF_TARGET         ?= snowflake
SF_LOADER_ROLE    ?= C360_LOADER
SF_TRANSFORM_ROLE ?= C360_TRANSFORMER

snowflake-setup:  ## run snowflake/00 + 01 as ACCOUNTADMIN (instead of a worksheet)
	$(PY) -m c360.snowflake_setup

snowflake-check:  ## test the connection with the current .env
	SNOWFLAKE_ROLE=$(SF_TRANSFORM_ROLE) $(PY) -m c360.snowflake_loader --check

snowflake-load:   ## PUT + COPY bronze parquet into DXP_DEV.BRONZE
	SNOWFLAKE_ROLE=$(SF_LOADER_ROLE) SNOWFLAKE_WAREHOUSE=C360_LOAD_WH $(PY) -m c360.snowflake_loader

snowflake-build:  ## dbt build on Snowflake: tags, masking, row access, grants applied (unit tests run in CI on DuckDB)
	cd dbt && SNOWFLAKE_ROLE=$(SF_TRANSFORM_ROLE) dbt build --target $(SF_TARGET) --exclude-resource-type unit_test
	$(PY) -m c360.dbt_errors

snowflake-run: snowflake-load snowflake-build

airflow-up:       ## local Airflow 3 (needs Docker): http://localhost:8080
	docker compose -f orchestration/docker-compose.yml up --build

clean:
	$(PY) -m c360.pipeline clean
	rm -rf dbt/target dbt/logs
