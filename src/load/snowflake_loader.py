from __future__ import annotations

import argparse
import os
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from src.load.ingestion_diary import append_ingestion_diary_entry
from src.load.snowflake_connection import connect_from_env


@dataclass
class SnowflakeConfig:
    account: str
    user: str
    password: str | None
    role: str
    warehouse: str
    database: str
    schema: str


@dataclass
class CopySummary:
    files_seen: int
    files_loaded: int
    rows_loaded: int


def insert_ingestion_audit(
    cursor,
    *,
    batch_id: str,
    dag_id: str,
    run_id: str,
    partition_date: date,
    source: str,
    stage_path: str,
    files_seen: int,
    files_loaded: int,
    rows_loaded: int,
    started_ts: datetime,
    ended_ts: datetime,
    status: str,
    notes: str,
) -> None:
    cursor.execute(
        """
        insert into raw.ingestion_audit (
          batch_id,
          dag_id,
          run_id,
          partition_date,
          source,
          stage_path,
          file_count,
          files_seen,
          row_count,
          started_ts,
          ended_ts,
          status,
          notes
        )
        values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            batch_id,
            dag_id,
            run_id,
            partition_date,
            source,
            stage_path,
            files_loaded,
            files_seen,
            rows_loaded,
            started_ts,
            ended_ts,
            status,
            notes,
        ),
    )


def _normalize_stage(stage: str) -> str:
    stage = stage.strip()
    return stage if stage.startswith("@") else f"@{stage}"


def _normalize_path_part(value: str) -> str:
    return value.strip("/")


def _partition_dir(input_dir: Path, run_date: date) -> Path:
    return input_dir / "jobs" / "us" / f"{run_date.year:04d}" / f"{run_date.month:02d}" / f"{run_date.day:02d}"


def _partition_stage_prefix(stage_prefix: str, run_date: date) -> str:
    prefix = _normalize_path_part(stage_prefix)
    suffix = f"{run_date.year:04d}/{run_date.month:02d}/{run_date.day:02d}"
    return f"{prefix}/{suffix}" if prefix else suffix


def list_jsonl_files(input_dir: Path) -> list[Path]:
    return sorted(p for p in input_dir.rglob("*.jsonl") if p.is_file())


def connect(cfg: SnowflakeConfig):
    return connect_from_env(
        schema_override=cfg.schema,
        autocommit=True,
    )


def run_put(cursor, file_path: Path, stage: str, stage_prefix: str, input_dir: Path) -> None:
    rel_parent = file_path.parent.relative_to(input_dir).as_posix()
    target = f"{stage}/{rel_parent}" if rel_parent != "." else stage
    sql = f"PUT 'file://{file_path.resolve().as_posix()}' {target} auto_compress=false overwrite=true"
    cursor.execute(sql)


def run_copy(cursor, stage: str, stage_prefix: str) -> CopySummary:
    prefix = _normalize_path_part(stage_prefix)
    from_path = f"{stage}/{prefix}" if prefix else stage

    sql = f"""
    copy into raw.job_postings (
      ingest_ts,
      source,
      job_id,
      raw_json,
      file_name,
      file_row_number
    )
    from (
      select
        current_timestamp()::timestamp_ntz as ingest_ts,
        coalesce($1:source::string, 'unknown') as source,
        $1:job_id::string as job_id,
        $1 as raw_json,
        metadata$filename as file_name,
        metadata$file_row_number as file_row_number
      from {from_path}
    )
    file_format = (format_name = raw.jsonl_format)
    pattern = '.*\\\\.jsonl'
    on_error = 'CONTINUE'
    """
    cursor.execute(sql)
    rows = cursor.fetchall()
    columns = [col[0].lower() for col in cursor.description] if cursor.description else []

    files_seen = len(rows)
    files_loaded = 0
    rows_loaded = 0
    for row in rows:
        row_map = {columns[i]: row[i] for i in range(min(len(columns), len(row)))}
        status = str(row_map.get("status", "")).upper()
        if status in {"LOADED", "PARTIALLY_LOADED"}:
            files_loaded += 1
        rows_loaded += int(row_map.get("rows_loaded") or 0)

    return CopySummary(files_seen=files_seen, files_loaded=files_loaded, rows_loaded=rows_loaded)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Upload JSONL files to Snowflake stage and run COPY INTO raw table.")
    parser.add_argument("--input-dir", type=str, required=True)
    parser.add_argument("--stage", type=str, default=os.getenv("SNOWFLAKE_STAGE", "@raw.job_postings_stage"))
    parser.add_argument("--stage-prefix", type=str, default=os.getenv("SNOWFLAKE_STAGE_PREFIX", "jobs/us"))
    parser.add_argument("--run-date", type=str, default=os.getenv("RUN_DATE", ""))
    parser.add_argument("--all-files", action="store_true", help="Load every JSONL file under input-dir instead of a single daily partition.")
    parser.add_argument("--skip-put", action="store_true", help="Skip PUT and only run COPY INTO.")
    parser.add_argument("--skip-copy", action="store_true", help="Skip COPY INTO.")
    return parser.parse_args()


def load_sf_config() -> SnowflakeConfig:
    return SnowflakeConfig(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        role=os.getenv("SNOWFLAKE_ROLE", "SYSADMIN"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "JOB_MARKET"),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
    )


def main() -> None:
    load_dotenv()
    args = parse_args()

    input_dir = Path(args.input_dir)
    if not input_dir.exists():
        raise FileNotFoundError(f"Input directory not found: {input_dir}")

    run_date = date.fromisoformat(args.run_date) if args.run_date.strip() else date.today()
    stage = _normalize_stage(args.stage)
    batch_id = str(uuid.uuid4())
    dag_id = os.getenv("AIRFLOW_CTX_DAG_ID", "manual_loader")
    run_id = os.getenv("AIRFLOW_CTX_DAG_RUN_ID", f"manual__{run_date.isoformat()}")
    source = os.getenv("SOURCE_NAME", "job_api")
    started_ts = datetime.now(timezone.utc).replace(tzinfo=None)

    if args.all_files:
        files = list_jsonl_files(input_dir)
        copy_stage_prefix = _normalize_path_part(args.stage_prefix)
    else:
        partition_dir = _partition_dir(input_dir, run_date)
        files = list_jsonl_files(partition_dir) if partition_dir.exists() else []
        copy_stage_prefix = _partition_stage_prefix(args.stage_prefix, run_date)

    do_put = not args.skip_put and bool(files)
    do_copy = not args.skip_copy and (do_put or args.skip_put)
    if not files and not args.skip_put:
        print("No JSONL files found for this partition. Skipping PUT/COPY.")

    sf_cfg = load_sf_config()
    copy_summary = CopySummary(files_seen=0, files_loaded=0, rows_loaded=0)
    status = "success"
    notes = ""

    with connect(sf_cfg) as conn:
        with conn.cursor() as cur:
            try:
                if do_put:
                    for file_path in files:
                        run_put(cur, file_path=file_path, stage=stage, stage_prefix=copy_stage_prefix, input_dir=input_dir)
                    print(f"PUT completed for {len(files)} file(s).")

                if do_copy:
                    copy_summary = run_copy(cur, stage=stage, stage_prefix=copy_stage_prefix)
                    print(
                        "COPY INTO raw.job_postings completed. "
                        f"files_seen={copy_summary.files_seen}, files_loaded={copy_summary.files_loaded}, rows_loaded={copy_summary.rows_loaded}."
                    )
                elif not files and not args.skip_put:
                    status = "skipped_no_files"
                    notes = "No JSONL files found for the requested partition."
            except Exception as exc:
                status = "failed"
                notes = str(exc)[:1000]
                raise
            finally:
                ended_ts = datetime.now(timezone.utc).replace(tzinfo=None)
                insert_ingestion_audit(
                    cur,
                    batch_id=batch_id,
                    dag_id=dag_id,
                    run_id=run_id,
                    partition_date=run_date,
                    source=source,
                    stage_path=copy_stage_prefix,
                    files_seen=copy_summary.files_seen if do_copy else len(files),
                    files_loaded=copy_summary.files_loaded if do_copy else len(files),
                    rows_loaded=copy_summary.rows_loaded,
                    started_ts=started_ts,
                    ended_ts=ended_ts,
                    status=status,
                    notes=notes,
                )

    if do_copy and copy_summary.rows_loaded > 0:
        append_ingestion_diary_entry(
            run_date=run_date,
            source=source,
            files_loaded=copy_summary.files_loaded,
            rows_loaded=copy_summary.rows_loaded,
            stage_prefix=copy_stage_prefix,
        )


if __name__ == "__main__":
    main()
