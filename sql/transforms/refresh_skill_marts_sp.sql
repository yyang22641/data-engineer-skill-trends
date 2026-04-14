use database {{SNOWFLAKE_DATABASE}};

create or replace procedure analytics.sp_refresh_skill_marts()
returns string
language sql
as
$$
begin
  truncate table analytics.skill_frequency_by_month;

  insert into analytics.skill_frequency_by_month (
    month_start,
    skill,
    posting_count,
    distinct_company_count,
    refresh_ts
  )
  select
    c.posted_month as month_start,
    f.value::string as skill,
    count(*) as posting_count,
    count(distinct c.company) as distinct_company_count,
    current_timestamp()::timestamp_ntz as refresh_ts
  from clean.job_postings c,
       lateral flatten(input => c.skills_array) f
  where c.posted_month is not null
  group by 1, 2;

  truncate table analytics.skill_cooccurrence_by_month;

  insert into analytics.skill_cooccurrence_by_month (
    month_start,
    skill_left,
    skill_right,
    cooccur_posting_count,
    refresh_ts
  )
  with exploded as (
    select
      c.job_pk,
      c.posted_month,
      f.value::string as skill
    from clean.job_postings c,
         lateral flatten(input => c.skills_array) f
    where c.posted_month is not null
  )
  select
    e1.posted_month as month_start,
    least(e1.skill, e2.skill) as skill_left,
    greatest(e1.skill, e2.skill) as skill_right,
    count(distinct e1.job_pk) as cooccur_posting_count,
    current_timestamp()::timestamp_ntz as refresh_ts
  from exploded e1
  join exploded e2
    on e1.job_pk = e2.job_pk
   and e1.skill < e2.skill
  group by 1, 2, 3;

  truncate table analytics.skill_trends_summary;

  insert into analytics.skill_trends_summary (
    skill,
    latest_month,
    latest_posting_count,
    prev_month_posting_count,
    mom_growth_pct,
    refresh_ts
  )
  with ranked as (
    select
      skill,
      month_start,
      posting_count,
      row_number() over (partition by skill order by month_start desc) as rn
    from analytics.skill_frequency_by_month
  ),
  latest as (
    select skill, month_start, posting_count
    from ranked
    where rn = 1
  ),
  prev as (
    select skill, month_start, posting_count
    from ranked
    where rn = 2
  )
  select
    l.skill,
    l.month_start as latest_month,
    l.posting_count as latest_posting_count,
    coalesce(p.posting_count, 0) as prev_month_posting_count,
    case
      when coalesce(p.posting_count, 0) = 0 then null
      else round(((l.posting_count - p.posting_count) * 100.0) / p.posting_count, 2)
    end as mom_growth_pct,
    current_timestamp()::timestamp_ntz as refresh_ts
  from latest l
  left join prev p on l.skill = p.skill;

  return 'OK';
end;
$$;
