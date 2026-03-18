# Airflow Orchestration

DAG file: `airflow/dags/de_skill_trends_pipeline.py`

## What it does
1. Collects job postings from API.
2. Loads partitioned JSONL into Snowflake raw table.
3. Runs either SQL-based transform or dbt build (controlled by `TRANSFORM_MODE`).
4. Refreshes analytics marts.
5. Executes data quality gates.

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
