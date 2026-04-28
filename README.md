# Data Engineer Skill Trends Pipeline

This project collects U.S. Data Engineer job postings, stores the raw payloads in Snowflake, transforms them into a deduplicated model, and builds analytics tables for Tableau.

This repository reflects the final submission version of the project and keeps the implementation, SQL, orchestration, and dashboard-facing views in one place.

The pipeline is built around a simple idea:

1. keep the raw data,
2. make the transformed layer reproducible,
3. track pipeline health with audit tables,
4. expose trend tables for dashboard use.

## What This Repository Contains

- A Python collector for Adzuna job postings
- Snowflake load scripts for staged JSONL files
- SQL transforms for `RAW`, `CLEAN`, and `ANALYTICS`
- Airflow DAGs for daily ingestion
- Audit tables for ingestion, transform, and data quality checks
- Tableau-ready views for pipeline health and trend reporting

## Architecture

```text
Adzuna API
  -> Airflow daily ingestion
  -> Python collector
  -> JSONL files partitioned by logical date
  -> Snowflake internal stage
  -> COPY INTO RAW.JOB_POSTINGS
  -> MERGE INTO CLEAN.JOB_POSTINGS
  -> ANALYTICS tables and dashboard views
  -> Tableau dashboard
```

Main warehouse layers:

- `RAW`: append-only raw JSON and ingestion audit
- `CLEAN`: deduplicated job postings and transform / DQ audit
- `ANALYTICS`: trend tables and Tableau-facing views

## Repository Layout

```text
.
├── airflow/                  # local Airflow config and DAGs
├── connection_tests/         # Snowflake/dbt capability checks
├── dbt/                      # optional dbt project
├── docs/                     # architecture, operations, roadmap
├── logs/                     # local ingestion diary
├── sql/
│   ├── ddl/                  # schemas, tables, tasks, audit DDL
│   ├── transforms/           # merge and backfill SQL
│   └── analytics/            # marts and dashboard views
├── src/
│   ├── ingest/               # API collector and burst simulator
│   ├── load/                 # Snowflake loader and connection code
│   ├── orchestration/        # Airflow task helpers and audit runners
│   ├── transform/            # skill extraction logic
│   └── analysis/             # Streamlit prototype
├── tests/                    # unit tests
├── Makefile
├── requirements.txt
├── requirements-orchestration.txt
└── sample.env
```

## Requirements

- Python 3.11+ or 3.12
- Snowflake account with access to:
  - warehouse
  - database
  - schema creation
  - stage creation
  - table creation
- Adzuna API credentials
- Tableau Desktop if you want to use the dashboard

## Environment Setup

Create a virtual environment and install the base dependencies:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

For Airflow and dbt:

```bash
pip install -r requirements-orchestration.txt
```

Copy the example environment file:

```bash
cp sample.env .env
```

Fill in at least:

```env
SNOWFLAKE_ACCOUNT=
SNOWFLAKE_USER=
SNOWFLAKE_ROLE=
SNOWFLAKE_WAREHOUSE=
SNOWFLAKE_DATABASE=
SNOWFLAKE_SCHEMA=RAW

JOB_API_URL=https://api.adzuna.com/v1/api/jobs/us/search/1
JOB_API_APP_ID=
JOB_API_KEY=
SOURCE_NAME=adzuna_us
```

## Snowflake Authentication

This project supports multiple Snowflake login paths.

Most of the development in this repository was run with key-pair authentication.

Typical options:

- Username/password
- External browser / school SSO
- Programmatic access token
- RSA key-pair authentication

For key-pair authentication:

```env
SNOWFLAKE_AUTHENTICATOR=snowflake
SNOWFLAKE_PRIVATE_KEY_PATH=/absolute/path/to/snowflake_key.p8
SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=
```

## Check the Snowflake Environment First

Before running the pipeline, verify that the account and permissions work:

```bash
make conn-test
```

This checks:

- Snowflake connectivity
- current warehouse / database / schema access
- whether the account can create tables, views, stages, procedures, streams, and tasks
- whether dbt is installed and configured

## Initialize Snowflake Objects

Run the base DDL:

```bash
make sql-init
```

This creates:

- schemas
- stage
- raw, clean, and analytics tables
- dbt support objects
- audit enhancements

Optional warehouse-native orchestration objects:

```bash
make sql-streams
make sql-streams-resume
```

## Collect and Load Data

Collect one batch from Adzuna and write JSONL files:

```bash
make collect
```

Upload and load the JSONL files into Snowflake:

```bash
make load
```

What this does:

- uploads JSONL files to `@raw.job_postings_stage`
- runs `COPY INTO raw.job_postings`
- writes a record to `raw.ingestion_audit`
- appends a human-readable line to `logs/ingestion_diary.md`

## Run the Transform Layer

Run the SQL transforms:

```bash
make sql-transforms
```

This updates:

- `clean.job_postings`
- analytics marts

For audited transform execution and DQ checks, use the Airflow full pipeline or the Python orchestration helpers in `src/orchestration/`.

## Backfill and Dashboard Views

This repository includes SQL to backfill missing ingestion audit history from `raw.job_postings` and to build Tableau-ready views.

Backfill historical ingestion audit rows:

```bash
make sql-audit-backfill
```

Build dashboard views:

```bash
make sql-dashboard-views
```

Main dashboard views:

- `analytics.vw_dashboard_ingestion_daily`
- `analytics.vw_dashboard_ingestion_calendar`
- `analytics.vw_dashboard_latest_transform`
- `analytics.vw_dashboard_latest_dq`

## Run the Daily Airflow Ingestion DAG

Start local Airflow:

```bash
make airflow-standalone
```

Use the DAG:

- `de_skill_trends_ingest_daily`

This DAG is intended to:

- pull data from Adzuna
- write partitioned JSONL files
- load `RAW`
- write ingestion audit records

The full pipeline DAG is available, but the daily ingest DAG is the main scheduled path.

## Data Model

### RAW

`raw.job_postings`

- append-only
- stores full JSON payloads
- supports replay and auditing

`raw.ingestion_audit`

- one row per load event
- partition date
- row count
- file count
- status
- timestamps

### CLEAN

`clean.job_postings`

- one latest logical row per `job_pk`
- structured job fields
- skill arrays
- first seen / last seen timestamps

Deduplication:

- use `source:job_id` when `job_id` exists
- otherwise build a fingerprint from normalized job fields

Audit tables:

- `clean.transform_audit`
- `clean.data_quality_audit`

### ANALYTICS

Main marts:

- `analytics.skill_frequency_by_month`
- `analytics.skill_trends_summary`
- `analytics.skill_cooccurrence_by_month`

## Skill Extraction

The transform layer extracts several skill signals from job descriptions:

- `skills_array`: required skills
- `optional_skills_array`: preferred skills
- `negated_skills_array`: explicitly negated skills
- `all_detected_skills_array`: all detected skills for diagnostics

Current checks in the data quality layer include:

- duplicate `job_pk`
- missing required fields
- skill coverage percentage
- negation-heavy rows

## Tableau Dashboard

The Tableau dashboard is built from Snowflake analytics and audit views.

Main sections:

- Pipeline KPIs
- Daily ingestion volume
- Pipeline calendar
- Monthly skill trends
- Top skills in latest snapshot
- Latest data quality checks

The dashboard is intended to answer two questions:

1. Is the pipeline healthy?
2. What skills are trending in Data Engineer job postings?

## Useful Commands

```bash
make conn-test              # check Snowflake/dbt connectivity and permissions
make sql-init               # create schemas, tables, stage, and audit objects
make collect                # pull data from Adzuna and write JSONL
make load                   # PUT + COPY into raw.job_postings
make sql-transforms         # merge into CLEAN and rebuild analytics marts
make sql-audit-backfill     # backfill raw.ingestion_audit from historical RAW
make sql-dashboard-views    # create Tableau-facing dashboard views
make sql-streams            # create Snowflake streams/tasks
make sql-streams-resume     # enable Snowflake tasks
make airflow-standalone     # run local Airflow
make dashboard              # launch the Streamlit prototype
make test                   # run unit tests
```

## Current Scope and Limits

- The main production-style path is daily micro-batch ingestion, not real-time streaming.
- Kafka is included as a burst simulation path, not as the default ingestion path.
- Tableau is the main dashboard target; Streamlit is included as a lightweight prototype.
- The project uses logical partition dates in the ingestion layer, so the latest partition may be one day behind the wall-clock execution date.

## Documentation

- [Architecture](./docs/ARCHITECTURE.md)
- [Airflow Operations](./docs/ORCHESTRATION_AIRFLOW.md)
- [Data Quality Notes](./docs/DATA_QUALITY.md)
- [Operations Guide](./docs/OPERATIONS.md)
- [12-Week Roadmap](./docs/ROADMAP_12_WEEKS.md)

## Status

What is already working:

- Snowflake connectivity checks
- Daily ingest DAG
- raw load into Snowflake
- audited transform runs
- data quality audit tables
- Tableau-ready analytics and audit views

What is still iterative:

- dashboard polish
- analytics expansion
- simulated burst-load scenarios
