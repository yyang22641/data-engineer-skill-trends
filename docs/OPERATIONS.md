# Operations Runbook

## 1. Daily Run Sequence
1. Run collector to fetch latest job postings.
2. Write partitioned JSONL files to `data/raw/jobs/us/YYYY/MM/DD`.
3. Upload files to Snowflake stage.
4. Execute `COPY INTO raw.job_postings`.
5. Execute transform into `clean.job_postings` (SQL merge or dbt build).
6. Refresh analytics marts.
7. Validate quality checks and publish dashboard.
8. Track run metadata and alert on threshold violations.

## 2. Commands
```bash
# Collect and write JSONL
python -m src.ingest.collector

# Upload and load (PUT + COPY)
python -m src.load.snowflake_loader --input-dir data/raw --stage @raw.job_postings_stage --stage-prefix jobs/us
```

Transform/analytics SQL:
- `sql/transforms/merge_raw_to_clean.sql`
- `sql/analytics/build_skill_marts.sql`

dbt option:
- `cd dbt && dbt deps && dbt seed && dbt run && dbt test`

Airflow option:
- Trigger DAG: `de_skill_trends_pipeline`
- Control mode by env: `TRANSFORM_MODE=sql|dbt`

## 3. Backfill Procedure
1. Choose date range and locate partition files.
2. Upload missing files to stage paths.
3. Run `COPY INTO raw.job_postings` with file filter.
4. Rerun merge SQL and analytics SQL.
5. Compare monthly row counts against baseline.

## 4. Failure Handling
API failure:
- Retry with exponential backoff.
- Store partial batch and continue next window.

COPY failure:
- Inspect load history and rejected rows.
- Fix malformed JSON and replay affected files.

MERGE failure:
- Validate staging CTE output.
- Re-run idempotently after correction.

dbt failure:
- Run `dbt test` to isolate broken model assumptions.
- Check source freshness and seed/model dependencies.
- Re-run selective models with `dbt run --select <model>+`.

Airflow failure:
- Re-run from failed task in UI.
- Use task logs to identify stage/API/SQL issues.
- Keep `max_active_runs=1` to avoid overlapping replays.

## 5. Monitoring Metrics
- `ingested_rows`
- `loaded_rows_raw`
- `rows_inserted_clean`
- `rows_updated_clean`
- `dedup_ratio`
- `skill_coverage_rate`
- `optional_skill_rate`
- `negated_skill_rate`
- `pipeline_duration_seconds`

## 6. Alert Thresholds
- `dedup_ratio` sudden change > 20% day-over-day
- `skill_coverage_rate` below 60%
- `COPY` error rate above 1%
- pipeline duration > 2x moving 7-day average

## 7. Change Management
- Apply DDL changes through versioned SQL files.
- Keep backward-compatible schema evolution for raw payload parsing.
- For breaking changes, run side-by-side table migration and swap after validation.
