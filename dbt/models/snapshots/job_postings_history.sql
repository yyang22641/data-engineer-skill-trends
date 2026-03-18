{% snapshot job_postings_history %}

{{
  config(
    target_database='JOB_MARKET',
    target_schema='HISTORY',
    unique_key='job_pk',
    strategy='check',
    check_cols=['title', 'company', 'location', 'description_text', 'skills_array'],
    invalidate_hard_deletes=True
  )
}}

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
    fingerprint,
    first_seen_ts,
    last_seen_ts,
    updated_ts
from {{ ref('clean_job_postings') }}

{% endsnapshot %}
