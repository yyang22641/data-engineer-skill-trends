with ranked as (
    select
        *,
        row_number() over (partition by job_pk order by ingest_ts desc) as rn
    from {{ ref('int_job_postings_keyed') }}
)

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
    ingest_ts as last_seen_ts,
    ingest_ts as first_seen_ts,
    current_timestamp()::timestamp_ntz as updated_ts
from ranked
where rn = 1
