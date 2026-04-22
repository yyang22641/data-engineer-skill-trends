use database {{SNOWFLAKE_DATABASE}};
use schema analytics;

create or replace view analytics.vw_dashboard_ingestion_daily as
with latest_per_partition as (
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
  from raw.ingestion_audit
  qualify row_number() over (
    partition by partition_date, source
    order by coalesce(ended_ts, started_ts) desc, run_id desc
  ) = 1
)
select
  partition_date,
  source,
  stage_path,
  batch_id,
  dag_id,
  run_id,
  file_count,
  files_seen,
  row_count,
  started_ts,
  ended_ts,
  status,
  notes
from latest_per_partition;

create or replace view analytics.vw_dashboard_ingestion_calendar as
with bounds as (
  select
    coalesce(min(partition_date), current_date() - 29) as min_partition_date,
    greatest(coalesce(max(partition_date), current_date()), current_date()) as max_partition_date
  from analytics.vw_dashboard_ingestion_daily
),
spine as (
  select
    dateadd(day, seq4(), b.min_partition_date) as partition_date
  from bounds b,
       table(generator(rowcount => 730))
  where dateadd(day, seq4(), b.min_partition_date) <= b.max_partition_date
),
daily as (
  select *
  from analytics.vw_dashboard_ingestion_daily
)
select
  s.partition_date,
  date_trunc('week', s.partition_date) as week_start,
  dayofweek(s.partition_date) + 1 as weekday_num,
  case dayofweek(s.partition_date)
    when 0 then 'Sun'
    when 1 then 'Mon'
    when 2 then 'Tue'
    when 3 then 'Wed'
    when 4 then 'Thu'
    when 5 then 'Fri'
    when 6 then 'Sat'
  end as weekday_label,
  monthname(s.partition_date) as month_name,
  day(s.partition_date) as day_of_month,
  coalesce(d.source, 'adzuna_us') as source,
  coalesce(d.row_count, 0) as row_count,
  coalesce(d.file_count, 0) as file_count,
  coalesce(d.files_seen, 0) as files_seen,
  coalesce(d.status, 'no_run') as status,
  iff(d.partition_date is not null, true, false) as has_run,
  d.run_id,
  d.stage_path,
  d.started_ts,
  d.ended_ts,
  d.notes
from spine s
left join daily d
  on d.partition_date = s.partition_date;

create or replace view analytics.vw_dashboard_latest_transform as
with ranked as (
  select
    dag_id,
    run_id,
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
    row_number() over (
      order by coalesce(ended_ts, started_ts, run_ts) desc, run_id desc
    ) as rn
  from clean.transform_audit
)
select
  dag_id,
  run_id,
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
from ranked
where rn = 1;

create or replace view analytics.vw_dashboard_latest_dq as
with ranked as (
  select
    dag_id,
    run_id,
    partition_date,
    checked_ts,
    check_name,
    check_value,
    threshold_rule,
    passed,
    severity,
    notes,
    row_number() over (
      partition by check_name
      order by checked_ts desc, run_id desc, passed desc
    ) as rn
  from clean.data_quality_audit
)
select
  dag_id,
  run_id,
  partition_date,
  checked_ts,
  check_name,
  check_value,
  threshold_rule,
  passed,
  severity,
  notes
from ranked
where rn = 1;
