use database {{SNOWFLAKE_DATABASE}};
use schema analytics;

create table if not exists analytics.skill_frequency_by_month (
  month_start date,
  skill string,
  posting_count number,
  distinct_company_count number,
  refresh_ts timestamp_ntz,
  constraint uq_skill_frequency unique (month_start, skill)
);

create table if not exists analytics.skill_cooccurrence_by_month (
  month_start date,
  skill_left string,
  skill_right string,
  cooccur_posting_count number,
  refresh_ts timestamp_ntz,
  constraint uq_skill_cooccurrence unique (month_start, skill_left, skill_right)
);

create table if not exists analytics.skill_trends_summary (
  skill string,
  latest_month date,
  latest_posting_count number,
  prev_month_posting_count number,
  mom_growth_pct number(10,2),
  refresh_ts timestamp_ntz,
  constraint uq_skill_trends unique (skill)
);
