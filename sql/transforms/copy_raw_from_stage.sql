use database {{SNOWFLAKE_DATABASE}};
use schema raw;

-- Replace <stage_path> with a concrete partition, e.g. jobs/us/2026/03/03/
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
  from @raw.job_postings_stage/<stage_path>
)
file_format = (format_name = raw.jsonl_format)
on_error = 'CONTINUE';
