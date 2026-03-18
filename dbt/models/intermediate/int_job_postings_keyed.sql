with src as (
    select * from {{ ref('stg_job_postings_raw') }}
),

keyed as (
    select
        ingest_ts,
        source,
        job_id,
        title,
        company,
        location,
        posted_date,
        date_trunc('month', posted_date)::date as posted_month,
        description_text,
        skills_array,
        optional_skills_array,
        negated_skills_array,
        all_detected_skills_array,
        sha2(
            concat_ws(
                '|',
                coalesce({{ normalize_text('title') }}, ''),
                coalesce({{ normalize_text('company') }}, ''),
                coalesce({{ normalize_text('location') }}, ''),
                coalesce({{ normalize_text('description_text') }}, ''),
                coalesce(to_varchar(posted_date), '')
            ),
            256
        ) as fingerprint,
        case
            when job_id is not null and trim(job_id) <> '' then source || ':' || job_id
            else source || ':fp:' || sha2(
                concat_ws(
                    '|',
                    coalesce({{ normalize_text('title') }}, ''),
                    coalesce({{ normalize_text('company') }}, ''),
                    coalesce({{ normalize_text('location') }}, ''),
                    coalesce({{ normalize_text('description_text') }}, ''),
                    coalesce(to_varchar(posted_date), '')
                ),
                256
            )
        end as job_pk
    from src
    where title is not null
      and company is not null
      and description_text is not null
)

select *
from keyed
