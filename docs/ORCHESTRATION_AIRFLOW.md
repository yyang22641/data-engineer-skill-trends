# Airflow Operating Model

## DAG
`de_skill_trends_pipeline` (every 6 hours)

Task chain:
- `collect_job_postings`
- `load_raw_to_snowflake`
- Branch:
  - `merge_raw_to_clean_sql` OR
  - `dbt_build`
- `refresh_skill_marts`
- `data_quality_gate`

## Retry strategy
- Task retries: 2
- Retry delay: 10 minutes
- Max active runs: 1

## Quality gate behavior
Pipeline fails if:
- duplicate `job_pk` exists in clean
- required fields are missing
- skill coverage rate falls below threshold

## Failure recovery
1. Fix source issue (API/credential/schema).
2. Replay from staged JSONL partition.
3. Re-run DAG from failed task.
4. Validate quality gate metrics.

## Why keep Snowflake Tasks too
- Airflow handles cross-system orchestration and observability.
- Snowflake Streams/Tasks provide warehouse-native fallback.
- Keep both for resilience and migration flexibility.
