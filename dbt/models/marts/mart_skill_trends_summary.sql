{{ config(materialized='table', alias='skill_trends_summary') }}

with ranked as (
    select
        skill,
        month_start,
        posting_count,
        row_number() over (partition by skill order by month_start desc) as rn
    from {{ ref('mart_skill_frequency_by_month') }}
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
left join prev p
  on l.skill = p.skill
