# Data Engineer Skill Trends Pipeline

A scalable, reproducible data pipeline for ingesting and analyzing U.S. Data Engineer job postings.

## Goals
- Ingest semi-structured job postings from public APIs.
- Preserve full raw payloads for replay and audit.
- Normalize and deduplicate into stable analytical entities.
- Extract skill signals from job descriptions.
- Track month-over-month skill demand trends.
- Validate behavior under burst and out-of-order workloads.

## High-Level Architecture
```text
Job API
  -> Python Collector
  -> JSONL micro-batches (date-partitioned)
  -> Snowflake stage
  -> COPY INTO raw.job_postings
  -> MERGE into clean.job_postings
  -> Build analytics aggregates
  -> Streamlit/Tableau dashboards
```

Optional stress path:
```text
Job templates -> Kafka producer -> Kafka consumer -> JSONL writer -> standard Snowflake load path
```

## Repository Layout
```text
.
├── airflow/
│   └── dags/
├── dbt/
│   ├── models/
│   ├── seeds/
│   └── dbt_project.yml
├── config/
│   └── skills.yml
├── connection_tests/
│   ├── run_connection_checks.py
│   └── README.md
├── data/
│   └── raw/
├── docs/
│   ├── ARCHITECTURE.md
│   ├── ORCHESTRATION_AIRFLOW.md
│   ├── ROADMAP_12_WEEKS.md
│   ├── DATA_QUALITY.md
│   └── OPERATIONS.md
├── sql/
│   ├── analytics/
│   ├── ddl/
│   └── transforms/
├── src/
│   ├── analysis/
│   ├── ingest/
│   ├── load/
│   └── transform/
├── Makefile
├── sample.env
├── requirements.txt
└── requirements-orchestration.txt
```

## Setup
1. Create a virtual environment and install dependencies.
2. Copy `sample.env` to `.env` and fill credentials.
3. Run account capability checks first (`connection_tests`).
4. Run Snowflake DDL and transformation SQL.
5. Collect and write raw JSONL batches.
6. Upload JSONL to stage and run `COPY INTO`.
7. Build transforms via SQL scripts or dbt project.
8. Build analytics tables and views.
9. Optionally schedule with Airflow DAG.

## Quick Start
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp sample.env .env

# Optional (Airflow + dbt)
pip install -r requirements-orchestration.txt
# This file uses Airflow/dbt versions pinned to work in the same environment.

# 0) check Snowflake/dbt environment and permissions
python -m connection_tests.run_connection_checks

# If your Snowflake account uses passkey or school SSO, set:
# SNOWFLAKE_AUTHENTICATOR=externalbrowser
# If you register an RSA public key on the Snowflake user, set:
# SNOWFLAKE_PRIVATE_KEY_PATH=/absolute/path/to/snowflake_key.p8
# SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=...  # optional if the key is encrypted
# If your account provides a Snowflake PAT, put it in:
# SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN

# 1) collect sample data and write JSONL
python -m src.ingest.collector

# 2) upload and load into raw
python -m src.load.snowflake_loader \
  --input-dir data/raw \
  --stage @raw.job_postings_stage \
  --stage-prefix jobs/us

# 3) run SQL transforms in Snowflake worksheet or CLI
# sql/transforms/merge_raw_to_clean.sql
# sql/analytics/build_skill_marts.sql

# 4) optional: dbt build
export DBT_PROFILES_DIR=$(pwd)/dbt
cd dbt
dbt deps && dbt seed && dbt run && dbt test

# 5) optional dashboard
streamlit run src/analysis/dashboard.py
```

## SQL Run Order
1. `sql/ddl/01_schemas_and_stage.sql`
2. `sql/ddl/02_raw_tables.sql`
3. `sql/ddl/03_clean_tables.sql`
4. `sql/ddl/04_analytics_tables.sql`
5. `sql/ddl/07_dbt_support_schemas.sql`
6. `sql/transforms/refresh_skill_marts_sp.sql`
7. `sql/transforms/merge_raw_to_clean.sql`
8. `sql/analytics/build_skill_marts.sql`
9. Optional orchestration: `sql/ddl/05_streams_and_tasks.sql`

## Makefile Targets
- `make collect`: run API ingestion and JSONL write.
- `make simulate`: generate burst duplicate/out-of-order events.
- `make profile`: local skill/company distribution check.
- `make load`: PUT + COPY into raw table.
- `make dbt-build`: run dbt deps/seed/run/test.
- `make conn-test`: run Snowflake/dbt connection and permission checks.
- `make conn-test-strict`: same checks with non-zero exit on FAIL.
- `make sql-streams`: create Snowflake stream/task objects.
- `make sql-streams-resume`: enable Snowflake tasks after validation.
- `make airflow-standalone`: run local Airflow standalone for scheduled orchestration.
- `make dashboard`: launch Streamlit trend dashboard.
- `make test`: run unit tests.

## Data Layers
- `raw.job_postings`: append-only snapshots, full `VARIANT` payload.
- `clean.job_postings`: one latest logical row per `job_pk`.
- `analytics.*`: monthly trends, skill frequencies, and co-occurrence.

## Skill Signal Model
- `skills_array`: required skills only (strict demand signal).
- `optional_skills_array`: preferred/nice-to-have mentions.
- `negated_skills_array`: explicitly negated skills (e.g., "no Terraform required").
- `all_detected_skills_array`: union of all categories for diagnostics.

## Idempotency and Dedup
- Primary dedup key:
  - `job_pk = source || ':' || job_id` when stable `job_id` exists.
  - Otherwise hash normalized core fields.
- Latest record chosen via `ROW_NUMBER() OVER (PARTITION BY job_pk ORDER BY ingest_ts DESC)`.
- `MERGE` updates changed fields and refreshes `last_seen_ts`.

## Data Quality and Reliability
- JSON schema checks at ingestion boundary.
- Required fields check in transform (`title`, `company`, `description_text`).
- Skill extraction quality checks (coverage and unknown rate).
- Retry with exponential backoff for API and Snowflake operations.
- Replay support from raw stage files.

## Orchestration Options
- Warehouse-native: Snowflake Streams + Tasks.
- Scheduler-native: Airflow DAG (`airflow/dags/de_skill_trends_pipeline.py`).
- Transform framework: dbt (`dbt/`).
- Fallbacks: cron + SQL scripts, GitHub Actions.

## 12-Week Delivery Plan
- Phase 1 (Weeks 1-4): ingestion hardening, raw load reliability, base SQL transforms.
- Phase 2 (Weeks 5-8): dbt migration, Airflow scheduling, DQ gates and backfill automation.
- Phase 3 (Weeks 9-12): analytics expansion, performance tuning, dashboard and reporting.

Detailed plan:
- [Architecture](./docs/ARCHITECTURE.md)
- [Airflow Operations](./docs/ORCHESTRATION_AIRFLOW.md)
- [12-Week Roadmap](./docs/ROADMAP_12_WEEKS.md)

## Cost and Performance Controls
- Cluster by `(posted_month, source)` for analytics marts.
- Micro-batch files sized for efficient `COPY INTO`.
- Use separate warehouses for load vs transform.
- Auto-suspend warehouses and monitor credits.

## Security
- Use least-privilege Snowflake roles.
- Store secrets in environment variables or secret manager.
- Avoid logging raw PII; redact if needed.

## Next Enhancements
- Add SCD Type 2 history table for posting lifecycle.
- Add embedding-based skill extraction.
- Add near-real-time ingestion with Snowpipe Streaming.

## Scheduler Choice
- Recommended main scheduler: Airflow (`docs/ORCHESTRATION_AIRFLOW.md`).
- Snowflake Streams + Tasks: optional warehouse-native transform automation.
- Kafka: burst simulation only, not the primary daily scheduler.
