# Airflow Orchestration

This project can use Airflow as the primary external scheduler for daily or periodic ingestion.

## Recommended role split
- Airflow: `collect -> load RAW -> merge CLEAN -> refresh ANALYTICS -> quality gate`
- Snowflake Streams + Tasks: optional warehouse-native alternative for `RAW -> CLEAN -> ANALYTICS`
- Kafka: burst simulation only, not the main daily scheduler

## Recommended DAG split
- `de_skill_trends_ingest_daily`: daily scheduled ingestion only
- `de_skill_trends_pipeline`: full pipeline for manual or later scheduled runs

This split keeps daily collection stable while transforms and quality gates are still evolving.

## Default schedule
The DAGs read environment variables:
- `AIRFLOW_INGEST_SCHEDULE`: cron schedule for daily ingestion, default `0 8 * * *`
- `AIRFLOW_FULL_PIPELINE_SCHEDULE`: optional cron schedule for the full pipeline; blank means manual only
- `AIRFLOW_START_DATE`: ISO date, default `2026-03-03`

Examples:
```bash
export AIRFLOW_INGEST_SCHEDULE='0 8 * * *'   # daily
export AIRFLOW_INGEST_SCHEDULE='0 */6 * * *' # every 6 hours
export AIRFLOW_FULL_PIPELINE_SCHEDULE=''     # manual only
```

## Local run
Install orchestration dependencies first:
```bash
pip install -r requirements-orchestration.txt
```

Run Airflow locally:
```bash
make airflow-standalone
```

On macOS, the Make target sets `OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES` for the Airflow process. This works around Objective-C `fork()` safety issues that can cause local scheduler or worker hangs when Airflow spawns subprocesses.

DAG files:
- `airflow/dags/de_skill_trends_ingest_daily.py`
- `airflow/dags/de_skill_trends_pipeline.py`

## Daily ingest DAG flow
1. `collect_job_postings`
2. `load_raw_to_snowflake`

The ingest DAG passes Airflow logical date (`{{ ds }}`) into both steps, so reruns and backfills write/read the correct daily partition instead of defaulting to the wall-clock date.

Mock fallback is disabled for scheduled ingestion to prevent fake data from silently entering `RAW`.

## Full pipeline DAG flow
1. `collect_job_postings`
2. `load_raw_to_snowflake`
3. `merge_raw_to_clean_sql` or `dbt_build`
4. `refresh_skill_marts`
5. `data_quality_gate`

## Snowflake-native alternative
Create stream and tasks:
```bash
make sql-streams
```

Resume tasks:
```bash
make sql-streams-resume
```

Use this only if you want warehouse-managed transforms. For this project, Airflow is the recommended main scheduler.
