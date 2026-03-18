{{ config(materialized='table', alias='skill_cooccurrence_by_month') }}

with exploded as (
    select
        job_pk,
        posted_month,
        f.value::string as skill
    from {{ ref('clean_job_postings') }},
         lateral flatten(input => skills_array) f
    where posted_month is not null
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
group by 1, 2, 3
