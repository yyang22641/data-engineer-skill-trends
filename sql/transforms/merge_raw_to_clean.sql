use database {{SNOWFLAKE_DATABASE}};

merge into clean.job_postings t
using (
  with parsed as (
    select
      r.ingest_ts,
      r.source,
      r.job_id,
      coalesce(r.raw_json:title::string, r.raw_json:job_title::string) as title,
      coalesce(r.raw_json:company::string, r.raw_json:company_name::string) as company,
      coalesce(r.raw_json:location::string, r.raw_json:job_location::string) as location,
      try_to_date(coalesce(r.raw_json:posted_date::string, r.raw_json:date_posted::string)) as posted_date,
      coalesce(r.raw_json:description::string, r.raw_json:description_text::string) as description_text,
      coalesce(r.raw_json:skills_array, array_construct()) as skills_array,
      coalesce(r.raw_json:optional_skills_array, array_construct()) as optional_skills_array,
      coalesce(r.raw_json:negated_skills_array, array_construct()) as negated_skills_array,
      coalesce(r.raw_json:all_detected_skills_array, array_construct()) as all_detected_skills_array
    from raw.job_postings r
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
        concat_ws('|',
          coalesce(lower(trim(title)), ''),
          coalesce(lower(trim(company)), ''),
          coalesce(lower(trim(location)), ''),
          coalesce(lower(trim(description_text)), ''),
          coalesce(to_varchar(posted_date), '')
        ),
        256
      ) as fingerprint,
      case
        when job_id is not null and trim(job_id) <> '' then source || ':' || job_id
        else source || ':fp:' || sha2(
          concat_ws('|',
            coalesce(lower(trim(title)), ''),
            coalesce(lower(trim(company)), ''),
            coalesce(lower(trim(location)), ''),
            coalesce(lower(trim(description_text)), ''),
            coalesce(to_varchar(posted_date), '')
          ),
          256
        )
      end as job_pk
    from parsed
    where title is not null and company is not null and description_text is not null
  ),
  latest as (
    select *
    from keyed
    qualify row_number() over (partition by job_pk order by ingest_ts desc) = 1
  )
  select * from latest
) s
on t.job_pk = s.job_pk
when matched and (
  coalesce(t.source, '') <> coalesce(s.source, '')
  or coalesce(t.job_id, '') <> coalesce(s.job_id, '')
  or coalesce(t.title, '') <> coalesce(s.title, '')
  or coalesce(t.company, '') <> coalesce(s.company, '')
  or coalesce(t.location, '') <> coalesce(s.location, '')
  or coalesce(t.posted_date, '1900-01-01'::date) <> coalesce(s.posted_date, '1900-01-01'::date)
  or coalesce(t.posted_month, '1900-01-01'::date) <> coalesce(s.posted_month, '1900-01-01'::date)
  or coalesce(t.description_text, '') <> coalesce(s.description_text, '')
  or to_json(coalesce(t.skills_array, array_construct())) <> to_json(coalesce(s.skills_array, array_construct()))
  or to_json(coalesce(t.optional_skills_array, array_construct())) <> to_json(coalesce(s.optional_skills_array, array_construct()))
  or to_json(coalesce(t.negated_skills_array, array_construct())) <> to_json(coalesce(s.negated_skills_array, array_construct()))
  or to_json(coalesce(t.all_detected_skills_array, array_construct())) <> to_json(coalesce(s.all_detected_skills_array, array_construct()))
  or coalesce(t.fingerprint, '') <> coalesce(s.fingerprint, '')
  or coalesce(t.last_seen_ts, '1900-01-01'::timestamp_ntz) <> coalesce(s.ingest_ts, '1900-01-01'::timestamp_ntz)
) then update set
  source = s.source,
  job_id = s.job_id,
  title = s.title,
  company = s.company,
  location = s.location,
  posted_date = s.posted_date,
  posted_month = s.posted_month,
  description_text = s.description_text,
  skills_array = s.skills_array,
  optional_skills_array = s.optional_skills_array,
  negated_skills_array = s.negated_skills_array,
  all_detected_skills_array = s.all_detected_skills_array,
  fingerprint = s.fingerprint,
  last_seen_ts = s.ingest_ts,
  updated_ts = current_timestamp()
when not matched then insert (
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
) values (
  s.job_pk,
  s.source,
  s.job_id,
  s.title,
  s.company,
  s.location,
  s.posted_date,
  s.posted_month,
  s.description_text,
  s.skills_array,
  s.optional_skills_array,
  s.negated_skills_array,
  s.all_detected_skills_array,
  s.fingerprint,
  s.ingest_ts,
  s.ingest_ts,
  current_timestamp()
);
