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
with parsed as (
  select
    to_date(regexp_substr(file_name, '[0-9]{4}/[0-9]{2}/[0-9]{2}'), 'YYYY/MM/DD') as partition_date,
    source,
    regexp_replace(file_name, '/part-[^/]+\\.jsonl$', '') as stage_path,
    file_name,
    ingest_ts
  from raw.job_postings
  where file_name like 'jobs/us/%'
    and regexp_substr(file_name, '[0-9]{4}/[0-9]{2}/[0-9]{2}') is not null
),
daily as (
  select
    partition_date,
    source,
    stage_path,
    count(*) as row_count,
    count(distinct file_name) as file_count,
    min(ingest_ts) as started_ts,
    max(ingest_ts) as ended_ts
  from parsed
  where partition_date is not null
  group by 1, 2, 3
),
missing as (
  select
    sha2(concat_ws('|', 'historical_backfill', to_varchar(d.partition_date), d.source, d.stage_path), 256) as batch_id,
    'historical_backfill' as dag_id,
    'backfill__' || to_varchar(d.partition_date) as run_id,
    d.partition_date,
    d.source,
    d.stage_path,
    d.file_count as file_count,
    d.file_count as files_seen,
    d.row_count as row_count,
    d.started_ts,
    d.ended_ts,
    'success' as status,
    'backfilled from raw.job_postings' as notes
  from daily d
  left join raw.ingestion_audit a
    on a.partition_date = d.partition_date
   and a.source = d.source
   and a.stage_path = d.stage_path
  where a.partition_date is null
)
select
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
from missing;
