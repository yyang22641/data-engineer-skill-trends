# Data Quality Spec

## Quality Dimensions
- Completeness: required fields present in clean table.
- Uniqueness: one logical row per `job_pk` in clean layer.
- Validity: posted date and text fields meet format rules.
- Consistency: skill extraction output follows controlled vocabulary.
- Timeliness: expected daily ingestion and transform completion.

## Required Fields in Clean Layer
- `job_pk`
- `source`
- `title`
- `company`
- `description_text`

## Checks
1. Duplicate logical keys in clean layer:
```sql
select job_pk, count(*)
from clean.job_postings
group by 1
having count(*) > 1;
```

2. Missing required fields:
```sql
select count(*) as bad_rows
from clean.job_postings
where job_pk is null
   or source is null
   or title is null
   or company is null
   or description_text is null;
```

3. Suspicious posted dates:
```sql
select count(*) as bad_rows
from clean.job_postings
where posted_date < '2000-01-01'::date
   or posted_date > current_date + 7;
```

4. Skill coverage (share of rows with at least one skill):
```sql
select
  round(100.0 * avg(case when array_size(skills_array) > 0 then 1 else 0 end), 2) as skill_coverage_pct
from clean.job_postings;
```

5. Negation sanity (negated should not dominate all signals):
```sql
select
  round(100.0 * avg(case when array_size(negated_skills_array) > array_size(all_detected_skills_array) / 2 then 1 else 0 end), 2) as high_negation_rows_pct
from clean.job_postings
where array_size(all_detected_skills_array) > 0;
```

## Suggested Thresholds
- Duplicate `job_pk` count = 0
- Missing required fields < 2%
- Skill coverage >= 60%
- Bad date rows < 0.5%
- High-negation rows < 10%
