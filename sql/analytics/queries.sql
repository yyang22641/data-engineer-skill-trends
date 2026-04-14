use database {{SNOWFLAKE_DATABASE}};

-- Top skills in latest month
with latest_month as (
  select max(month_start) as m
  from analytics.skill_frequency_by_month
)
select
  s.skill,
  s.posting_count,
  s.distinct_company_count
from analytics.skill_frequency_by_month s
join latest_month lm on s.month_start = lm.m
order by s.posting_count desc
limit 20;

-- Fastest growing skills
select
  skill,
  latest_month,
  latest_posting_count,
  prev_month_posting_count,
  mom_growth_pct
from analytics.skill_trends_summary
where prev_month_posting_count >= 20
order by mom_growth_pct desc nulls last
limit 20;

-- Monthly trend for a selected skill
select
  month_start,
  posting_count
from analytics.skill_frequency_by_month
where skill = 'snowflake'
order by month_start;
