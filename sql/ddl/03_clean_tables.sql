use database {{SNOWFLAKE_DATABASE}};
use schema clean;

create table if not exists clean.job_postings (
  job_pk string not null,
  source string not null,
  job_id string,
  title string,
  company string,
  location string,
  posted_date date,
  posted_month date,
  description_text string,
  skills_array array,
  optional_skills_array array,
  negated_skills_array array,
  all_detected_skills_array array,
  fingerprint string,
  first_seen_ts timestamp_ntz,
  last_seen_ts timestamp_ntz,
  updated_ts timestamp_ntz,
  constraint pk_job_postings primary key (job_pk)
);

create table if not exists clean.transform_audit (
  run_id string,
  run_ts timestamp_ntz,
  source_rows number,
  deduped_rows number,
  inserted_rows number,
  updated_rows number,
  status string,
  notes string
);
