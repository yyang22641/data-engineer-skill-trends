{{
  config(
    materialized='incremental',
    alias='job_postings',
    unique_key='job_pk',
    incremental_strategy='merge',
    on_schema_change='sync_all_columns'
  )
}}

with latest as (
    select * from {{ ref('int_latest_job_postings') }}
),

upsert_ready as (
    select
        job_pk,
        source,
        job_id,
        title,
        company,
        location,
        posted_date,
        posted_month,
        description_text,
        skills_array,
        optional_skills_array,
        negated_skills_array,
        all_detected_skills_array,
        fingerprint,
        first_seen_ts,
        last_seen_ts,
        updated_ts
    from latest
)

select *
from upsert_ready

{% if is_incremental() %}
where last_seen_ts >= (
  select coalesce(max(last_seen_ts), '1900-01-01'::timestamp_ntz)
  from {{ this }}
)
{% endif %}
