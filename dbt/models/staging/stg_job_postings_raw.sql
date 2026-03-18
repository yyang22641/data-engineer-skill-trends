with src as (
    select *
    from {{ source('raw', 'job_postings') }}
),

parsed as (
    select
        ingest_ts,
        source,
        job_id,
        raw_json,
        file_name,
        file_row_number,
        coalesce(raw_json:title::string, raw_json:job_title::string) as title,
        coalesce(raw_json:company::string, raw_json:company_name::string) as company,
        coalesce(raw_json:location::string, raw_json:job_location::string) as location,
        try_to_date(coalesce(raw_json:posted_date::string, raw_json:date_posted::string)) as posted_date,
        coalesce(raw_json:description::string, raw_json:description_text::string) as description_text,
        coalesce(raw_json:skills_array, array_construct()) as skills_array,
        coalesce(raw_json:optional_skills_array, array_construct()) as optional_skills_array,
        coalesce(raw_json:negated_skills_array, array_construct()) as negated_skills_array,
        coalesce(raw_json:all_detected_skills_array, array_construct()) as all_detected_skills_array
    from src
)

select *
from parsed
