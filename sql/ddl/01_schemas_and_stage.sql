-- Run as role with privileges to create objects.
use database {{SNOWFLAKE_DATABASE}};

create schema if not exists raw;
create schema if not exists clean;
create schema if not exists analytics;

create file format if not exists raw.jsonl_format
  type = 'JSON'
  strip_outer_array = false
  compression = auto;

create stage if not exists raw.job_postings_stage
  file_format = raw.jsonl_format;
