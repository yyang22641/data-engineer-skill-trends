# Airflow Orchestration

Main DAG files:

- `airflow/dags/de_skill_trends_ingest_daily.py`
- `airflow/dags/de_skill_trends_pipeline.py`

## What it does
1. Collects job postings from the API.
2. Loads partitioned JSONL files into the Snowflake raw table.
3. Runs either SQL-based transforms or a dbt build (controlled by `TRANSFORM_MODE`).
4. Refreshes analytics marts.
5. Executes data quality gates.

For the final project flow, the daily ingest DAG is the main scheduled path and the full pipeline DAG is available for controlled runs and validation.

## Switch transform mode
- SQL mode (default): `TRANSFORM_MODE=sql`
- dbt mode: `TRANSFORM_MODE=dbt`

## Required env vars
- Snowflake credentials from `sample.env`
- Optional:
  - `PROJECT_ROOT`
  - `MAX_PAGES`
  - `TRANSFORM_MODE`

## Local test idea
Use Airflow standalone and trigger the DAG manually after running DDL setup in Snowflake.
