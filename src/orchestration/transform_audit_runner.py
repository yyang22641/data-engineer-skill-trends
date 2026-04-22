from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from snowflake.connector.errors import ProgrammingError

from src.load.snowflake_connection import connect_from_env
from src.orchestration.pipeline_tasks import render_sql_template

DEDUPED_ROWS_SQL = """
with parsed as (
  select
    r.ingest_ts,
    r.source,
    r.job_id,
    coalesce(r.raw_json:title::string, r.raw_json:job_title::string) as title,
    coalesce(r.raw_json:company::string, r.raw_json:company_name::string) as company,
    coalesce(r.raw_json:location::string, r.raw_json:job_location::string) as location,
    try_to_date(coalesce(r.raw_json:posted_date::string, r.raw_json:date_posted::string)) as posted_date,
    coalesce(r.raw_json:description::string, r.raw_json:description_text::string) as description_text
  from raw.job_postings r
),
keyed as (
  select
    ingest_ts,
    source,
    job_id,
    case
      when job_id is not null and trim(job_id) <> '' then source || ':' || job_id
      else source || ':fp:' || sha2(
        concat_ws('|',
          coalesce(lower(trim(title)), ''),
          coalesce(lower(trim(company)), ''),
          coalesce(lower(trim(location)), ''),
          coalesce(lower(trim(description_text)), ''),
          coalesce(to_varchar(posted_date), '')
        ),
        256
      )
    end as job_pk
  from parsed
  where title is not null and company is not null and description_text is not null
),
latest as (
  select *
  from keyed
  qualify row_number() over (partition by job_pk order by ingest_ts desc) = 1
)
select count(*) from latest
"""


@dataclass
class TransformAuditResult:
    run_id: str
    dag_id: str
    partition_date: date | None
    source_rows: int
    deduped_rows: int
    inserted_rows: int
    updated_rows: int
    status: str


def _sql_path() -> Path:
    return Path(__file__).resolve().parents[2] / "sql" / "transforms" / "merge_raw_to_clean.sql"


def _read_merge_sql() -> str:
    return render_sql_template(_sql_path().read_text(encoding="utf-8"))


def _scalar(cursor, query: str, params: tuple | None = None) -> int:
    cursor.execute(query, params or ())
    value = cursor.fetchone()[0]
    return int(value or 0)


def _insert_transform_audit(
    cursor,
    *,
    run_id: str,
    dag_id: str,
    partition_date: date | None,
    run_ts: datetime,
    started_ts: datetime,
    ended_ts: datetime,
    source_rows: int,
    deduped_rows: int,
    inserted_rows: int,
    updated_rows: int,
    status: str,
    dq_status: str,
    notes: str,
) -> None:
    cursor.execute(
        """
        insert into clean.transform_audit (
          run_id,
          dag_id,
          partition_date,
          run_ts,
          started_ts,
          ended_ts,
          source_rows,
          deduped_rows,
          inserted_rows,
          updated_rows,
          status,
          dq_status,
          notes
        )
        values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            run_id,
            dag_id,
            partition_date,
            run_ts,
            started_ts,
            ended_ts,
            source_rows,
            deduped_rows,
            inserted_rows,
            updated_rows,
            status,
            dq_status,
            notes,
        ),
    )


def run_merge_with_audit(
    *,
    run_id: str,
    dag_id: str,
    partition_date: str | None = None,
) -> TransformAuditResult:
    load_dotenv()
    partition = date.fromisoformat(partition_date) if partition_date else None
    started_ts = datetime.now(timezone.utc).replace(tzinfo=None)
    source_rows = 0
    deduped_rows = 0
    inserted_rows = 0
    updated_rows = 0
    status = "success"
    notes = ""

    with connect_from_env() as conn:
        with conn.cursor() as cur:
            try:
                source_rows = _scalar(cur, "select count(*) from raw.job_postings")
                deduped_rows = _scalar(cur, DEDUPED_ROWS_SQL)
                try:
                    conn.execute_string(_read_merge_sql())
                except ProgrammingError as exc:
                    if "Empty SQL statement" not in str(exc):
                        raise
                ended_ts = datetime.now(timezone.utc).replace(tzinfo=None)
                inserted_rows = _scalar(
                    cur,
                    """
                    select count(*)
                    from clean.job_postings
                    where first_seen_ts >= %s and first_seen_ts <= %s
                    """,
                    (started_ts, ended_ts),
                )
                updated_rows = _scalar(
                    cur,
                    """
                    select count(*)
                    from clean.job_postings
                    where updated_ts >= %s and updated_ts <= %s and first_seen_ts < %s
                    """,
                    (started_ts, ended_ts, started_ts),
                )
                notes = json.dumps(
                    {
                        "merge_sql_path": str(_sql_path()),
                        "partition_date": partition.isoformat() if partition else None,
                    },
                    ensure_ascii=True,
                )
            except Exception as exc:
                status = "failed"
                ended_ts = datetime.now(timezone.utc).replace(tzinfo=None)
                notes = json.dumps(
                    {
                        "error": str(exc)[:1000],
                        "merge_sql_path": str(_sql_path()),
                        "partition_date": partition.isoformat() if partition else None,
                    },
                    ensure_ascii=True,
                )
                _insert_transform_audit(
                    cur,
                    run_id=run_id,
                    dag_id=dag_id,
                    partition_date=partition,
                    run_ts=started_ts,
                    started_ts=started_ts,
                    ended_ts=ended_ts,
                    source_rows=source_rows,
                    deduped_rows=deduped_rows,
                    inserted_rows=inserted_rows,
                    updated_rows=updated_rows,
                    status=status,
                    dq_status="not_run",
                    notes=notes,
                )
                raise

            _insert_transform_audit(
                cur,
                run_id=run_id,
                dag_id=dag_id,
                partition_date=partition,
                run_ts=started_ts,
                started_ts=started_ts,
                ended_ts=ended_ts,
                source_rows=source_rows,
                deduped_rows=deduped_rows,
                inserted_rows=inserted_rows,
                updated_rows=updated_rows,
                status=status,
                dq_status="pending",
                notes=notes,
            )

    return TransformAuditResult(
        run_id=run_id,
        dag_id=dag_id,
        partition_date=partition,
        source_rows=source_rows,
        deduped_rows=deduped_rows,
        inserted_rows=inserted_rows,
        updated_rows=updated_rows,
        status=status,
    )
