from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

PROJECT_ROOT = Path(os.getenv("PROJECT_ROOT", Path(__file__).resolve().parents[2]))
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.orchestration.pipeline_tasks import (  # noqa: E402
    collect_jobs,
    load_raw_to_snowflake,
    run_data_quality_checks,
    run_dbt_build,
    run_sql_file,
    run_transform_with_audit,
)


def choose_transform_mode() -> str:
    mode = os.getenv("TRANSFORM_MODE", "sql").strip().lower()
    if mode == "dbt":
        return "dbt_build"
    return "merge_raw_to_clean_sql"


def _dag_schedule() -> str:
    return os.getenv("AIRFLOW_FULL_PIPELINE_SCHEDULE", "").strip() or None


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
    dag_id="de_skill_trends_pipeline",
    default_args=default_args,
    description="End-to-end Data Engineer skill trends pipeline",
    schedule=_dag_schedule(),
    start_date=_dag_start_date(),
    catchup=False,
    max_active_runs=1,
    tags=["data-engineering", "job-market", "snowflake"],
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

    route_transform = BranchPythonOperator(
        task_id="route_transform",
        python_callable=choose_transform_mode,
    )

    merge_raw_to_clean_sql = PythonOperator(
        task_id="merge_raw_to_clean_sql",
        python_callable=run_transform_with_audit,
        op_kwargs={
            "run_id": "{{ run_id }}",
            "dag_id": "{{ dag.dag_id }}",
            "partition_date": "{{ ds }}",
        },
    )

    dbt_build = PythonOperator(
        task_id="dbt_build",
        python_callable=run_dbt_build,
    )

    transform_done = EmptyOperator(task_id="transform_done", trigger_rule="none_failed_min_one_success")

    refresh_skill_marts = PythonOperator(
        task_id="refresh_skill_marts",
        python_callable=run_sql_file,
        op_kwargs={"sql_path": "sql/analytics/build_skill_marts.sql"},
    )

    data_quality_gate = PythonOperator(
        task_id="data_quality_gate",
        python_callable=run_data_quality_checks,
        op_kwargs={
            "run_id": "{{ run_id }}",
            "dag_id": "{{ dag.dag_id }}",
            "partition_date": "{{ ds }}",
        },
    )

    end = EmptyOperator(task_id="end")

    start >> collect >> load_raw >> route_transform
    route_transform >> merge_raw_to_clean_sql >> transform_done
    route_transform >> dbt_build >> transform_done
    transform_done >> refresh_skill_marts >> data_quality_gate >> end
