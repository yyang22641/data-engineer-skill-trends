from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(os.getenv("PROJECT_ROOT", Path(__file__).resolve().parents[2]))
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.orchestration.pipeline_tasks import collect_jobs, load_raw_to_snowflake  # noqa: E402


def _dag_schedule() -> str:
    return os.getenv("AIRFLOW_INGEST_SCHEDULE", os.getenv("AIRFLOW_SCHEDULE", "0 8 * * *"))


def _dag_start_date() -> datetime:
    raw = os.getenv("AIRFLOW_START_DATE", "2026-03-03").strip()
    return datetime.fromisoformat(raw)


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="de_skill_trends_ingest_daily",
    default_args=default_args,
    description="Daily Adzuna ingestion into Snowflake RAW",
    schedule=_dag_schedule(),
    start_date=_dag_start_date(),
    catchup=False,
    max_active_runs=1,
    tags=["data-engineering", "job-market", "snowflake", "ingestion"],
) as dag:
    start = EmptyOperator(task_id="start")

    collect = PythonOperator(
        task_id="collect_job_postings",
        python_callable=collect_jobs,
        op_kwargs={
            "max_pages": int(os.getenv("MAX_PAGES", "5")),
            "run_date": "{{ ds }}",
            "disable_mock": True,
        },
    )

    load_raw = PythonOperator(
        task_id="load_raw_to_snowflake",
        python_callable=load_raw_to_snowflake,
        op_kwargs={
            "input_dir": os.getenv("RAW_OUTPUT_DIR", "data/raw"),
            "stage": os.getenv("SNOWFLAKE_STAGE", "@raw.job_postings_stage"),
            "stage_prefix": os.getenv("SNOWFLAKE_STAGE_PREFIX", "jobs/us"),
            "run_date": "{{ ds }}",
        },
    )

    end = EmptyOperator(task_id="end")

    start >> collect >> load_raw >> end
