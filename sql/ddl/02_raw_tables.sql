use database {{SNOWFLAKE_DATABASE}};
use schema raw;

create table if not exists raw.job_postings (
  ingest_ts timestamp_ntz not null,
  source string not null,
  job_id string,
  raw_json variant not null,
  file_name string,
  file_row_number number,
  load_ts timestamp_ntz default current_timestamp()
);

create table if not exists raw.ingestion_audit (
  batch_id string,
  source string,
  stage_path string,
  file_count number,
  row_count number,
  started_ts timestamp_ntz,
  ended_ts timestamp_ntz,
  status string,
  notes string
);
