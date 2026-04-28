# Architecture: Data Engineer Skill Trends Pipeline

This document describes the final project architecture as implemented in the repository, with Snowflake as the system of record and Tableau as the main presentation layer.

## 1. Scope
This system ingests U.S. Data Engineer job postings, preserves raw snapshots, transforms records into deduplicated entities, and produces trend-focused analytics for technology skill demand.

## 2. Design Principles
- Reproducibility: any analytical result can be replayed from raw data.
- Idempotency: reruns do not introduce duplicate logical records.
- Scalability: micro-batch ingestion and warehouse-native transforms.
- Auditability: file-level lineage from stage files to analytics outputs.
- Pragmatism: simple defaults with clear upgrade paths.

## 3. End-to-End Flow
```text
[Job API]
    |
    v
[Collector service]
    |
    v
[JSONL micro-batches partitioned by date]
    |
    v
[Snowflake Stage]
    |
    v
[COPY INTO raw.job_postings]
    |
    v
[MERGE into clean.job_postings]
    |
    v
[analytics.skill_frequency_by_month]
[analytics.skill_cooccurrence_by_month]
[analytics.skill_trends_summary]
    |
    v
[BI (Streamlit/Tableau)]
```

Control planes:
```text
[Airflow DAG]
  -> triggers collector/load
  -> routes transform mode (SQL or dbt)
  -> enforces quality gate

[Snowflake Stream + Task]
  -> warehouse-native fallback for merge/mart refresh
```

Optional stress path:
```text
[Template records] -> [Kafka producer] -> [Kafka topic] -> [Consumer writer] -> JSONL path above
```

## 4. Non-Functional Targets
- Freshness: daily baseline; hourly optional.
- Data latency: <= 2 hours from API collection to analytics marts (daily mode).
- Availability: best-effort for student scope, recoverable from raw snapshots.
- Correctness: dedup precision >= 99% on known duplicate test set.
- Cost: warehouse auto-suspend and bounded micro-batch size.

## 5. Data Model

## 5.1 Raw Layer
Schema: `raw`
Table: `raw.job_postings`

Purpose:
- Immutable snapshots for replay, debugging, and audit.

Core columns:
- `ingest_ts TIMESTAMP_NTZ`
- `source STRING`
- `job_id STRING`
- `raw_json VARIANT`
- `file_name STRING`
- `file_row_number NUMBER`
- `load_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()`

Behavior:
- Append-only, no updates/deletes.

## 5.2 Clean Layer
Schema: `clean`
Table: `clean.job_postings`

Purpose:
- Canonical latest state per logical job posting.

Core columns:
- `job_pk STRING`
- `source STRING`
- `job_id STRING`
- `title STRING`
- `company STRING`
- `location STRING`
- `posted_date DATE`
- `posted_month DATE`
- `description_text STRING`
- `skills_array ARRAY` (required skills)
- `optional_skills_array ARRAY`
- `negated_skills_array ARRAY`
- `all_detected_skills_array ARRAY`
- `fingerprint STRING`
- `first_seen_ts TIMESTAMP_NTZ`
- `last_seen_ts TIMESTAMP_NTZ`
- `updated_ts TIMESTAMP_NTZ`

Behavior:
- `MERGE` upsert based on `job_pk`.

## 5.3 Analytics Layer
Schema: `analytics`

Tables:
- `analytics.skill_frequency_by_month`
- `analytics.skill_cooccurrence_by_month`
- `analytics.skill_trends_summary`

Purpose:
- Fast and stable data products for monthly trend analysis.

## 6. Dedup and Identity Strategy

Case A: stable platform id exists
- `job_pk = source || ':' || job_id`

Case B: no stable id
- `fingerprint = SHA2(normalized_title || '|' || normalized_company || '|' || normalized_location || '|' || normalized_description || '|' || posted_date, 256)`
- `job_pk = source || ':fp:' || fingerprint`

Selection rule:
- choose latest record by `ROW_NUMBER() OVER (PARTITION BY job_pk ORDER BY ingest_ts DESC)`.

## 7. Skill Extraction
Dictionary-driven extraction with controlled normalization and context scoring.

Normalization steps:
- lowercase
- punctuation stripping
- whitespace collapse

Matching strategy:
- case-insensitive keyword matching
- alias mapping (e.g. "amazon web services" -> `aws`)
- context-aware classification:
  - `required` when explicitly requested
  - `optional` for preferred/nice-to-have language
  - `negated` for explicit exclusions
- optional fuzzy mode only for known near-miss variants

Output:
- `skills_array ARRAY` (required skills)
- `optional_skills_array ARRAY`
- `negated_skills_array ARRAY`
- `all_detected_skills_array ARRAY`

## 8. Snowflake Load Pattern

File format:
- JSON Lines (`.jsonl`), one object per line.
- Path partitioning: `jobs/us/YYYY/MM/DD/part-xxxx.jsonl`

Stage:
- Default internal stage `raw.job_postings_stage`
- Optional external stage for production

Load mechanics:
- `PUT` uploads micro-batches.
- `COPY INTO raw.job_postings` parses JSON and records metadata.

## 9. Orchestration
Recommended baseline:
- `STREAM` on `raw.job_postings`
- Scheduled `TASK` to run:
  - `MERGE raw -> clean`
  - analytics refresh SQL

Why:
- minimal moving parts
- no external scheduler dependency
- easy recovery with SQL reruns

Fallbacks:
- dbt local/CI runs
- Airflow DAG scheduler (cross-system control plane)
- cron + SnowSQL scripts
- GitHub Actions workflow

## 9.1 Airflow Control Plane
DAG: `airflow/dags/de_skill_trends_pipeline.py`

Flow:
- collect postings
- load staged files to raw
- branch to SQL transform or dbt build
- refresh analytics marts
- enforce quality gate

Rationale:
- richer retry and observability than pure SQL tasks
- easier integration with external systems
- explicit run history and task-level failure points

## 9.2 dbt Transformation Plane
Project: `dbt/`

Model structure:
- `staging`: typed extraction from raw JSON payloads
- `intermediate`: keying, fingerprinting, latest-row logic
- `marts`: trend-ready aggregates
- `snapshots`: history table for change tracking

Rationale:
- versioned SQL and reusable tests
- CI-friendly data contract enforcement
- easier evolution for multi-developer collaboration

## 10. Data Quality Gates

Ingestion checks:
- JSON parseability
- non-empty payload
- source and ingest timestamp populated

Transform checks:
- required fields present for clean layer
- valid posted date range
- dedup ratio within expected bounds

Analytics checks:
- no negative or null counts
- month granularity complete for refresh window

Operational checks:
- stage file count vs raw row count reconciliation
- late-arriving row percentage tracking

## 11. Observability and Lineage
Track and expose:
- batch id
- source file path and row number
- load start/end timestamps
- rows ingested, rows merged, rows updated
- data quality pass/fail metrics

Recommended artifacts:
- `raw.ingestion_audit`
- `clean.transform_audit`

## 12. Security and Governance
- least-privilege roles (`INGEST_ROLE`, `TRANSFORM_ROLE`, `ANALYST_ROLE`)
- secrets in environment variables/secret manager
- optional PII scan/redaction on raw payload text fields
- schema evolution policy documented with backward-compat handling

## 13. Backfill and Replay Strategy
- replay any date partition from staged JSONL files
- rerun `COPY INTO` with file filtering
- rerun `MERGE` and analytics builds idempotently

## 14. Scalability Validation (Optional Kafka Test)
Test dimensions:
- duplicate injection rate
- out-of-order event delay distribution
- burst throughput

Success criteria:
- clean layer remains unique by `job_pk`
- late events update `last_seen_ts` correctly
- analytics monthly counts stay stable after reruns

## 15. Production Upgrade Path
- move to external stage + Snowpipe auto-ingest
- introduce SCD Type 2 history table
- apply semantic skill extraction model (NER/LLM-assisted)
- add CI for SQL and Python unit tests

## 16. 12-Week Execution Plan
See `docs/ROADMAP_12_WEEKS.md` for a phased delivery plan:
- Weeks 1-4: ingestion and core modeling
- Weeks 5-8: dbt + Airflow platformization
- Weeks 9-12: analytics expansion and production hardening
