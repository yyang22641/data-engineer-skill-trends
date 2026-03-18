{{ config(materialized='table', alias='skill_frequency_by_month') }}

with exploded as (
    select
        posted_month as month_start,
        company,
        f.value::string as skill
    from {{ ref('clean_job_postings') }},
         lateral flatten(input => skills_array) f
    where posted_month is not null
)

select
    month_start,
    skill,
    count(*) as posting_count,
    count(distinct company) as distinct_company_count,
    current_timestamp()::timestamp_ntz as refresh_ts
from exploded
group by 1, 2
