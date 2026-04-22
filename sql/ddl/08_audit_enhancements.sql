use database {{SNOWFLAKE_DATABASE}};

use schema raw;

alter table if exists raw.ingestion_audit add column if not exists dag_id string;
alter table if exists raw.ingestion_audit add column if not exists run_id string;
alter table if exists raw.ingestion_audit add column if not exists partition_date date;
alter table if exists raw.ingestion_audit add column if not exists files_seen number;

use schema clean;

alter table if exists clean.transform_audit add column if not exists dag_id string;
alter table if exists clean.transform_audit add column if not exists partition_date date;
alter table if exists clean.transform_audit add column if not exists started_ts timestamp_ntz;
alter table if exists clean.transform_audit add column if not exists ended_ts timestamp_ntz;
alter table if exists clean.transform_audit add column if not exists dq_status string;

create table if not exists clean.data_quality_audit (
  dag_id string,
  run_id string,
  partition_date date,
  checked_ts timestamp_ntz,
  check_name string,
  check_value float,
  threshold_rule string,
  passed boolean,
  severity string,
  notes string
);
