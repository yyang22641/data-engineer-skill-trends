# 12-Week Delivery Roadmap

## Outcome at Week 12
A production-style DE pipeline with reproducible ingestion, governed transformation logic, scheduler-managed operations, quality gates, and a dashboard interface for skill trend analysis.

## Phase 1: Foundations (Weeks 1-4)

### Week 1
- Finalize Snowflake object model (`RAW/CLEAN/ANALYTICS`).
- Establish ingestion contracts (required JSON fields, error handling).
- Create baseline collector and JSONL partition convention.

### Week 2
- Build stage upload + `COPY INTO` loader.
- Add ingestion audit tables and run metadata.
- Define recovery process for malformed records and replay.

### Week 3
- Implement dedup and `MERGE` logic into clean layer.
- Add key strategy (`source:job_id` + fallback fingerprint).
- Validate idempotent reruns and late-arriving updates.

### Week 4
- Build first analytics marts (frequency/cooccurrence/trends).
- Validate baseline data quality checks.
- Freeze V1 contract for downstream consumers.

## Phase 2: Platformization (Weeks 5-8)

### Week 5
- Build dbt project graph (`staging -> intermediate -> marts`).
- Add dbt tests and seed reference data.
- Add snapshot-based history (`job_postings_history`).

### Week 6
- Introduce Airflow DAG orchestration and retries.
- Implement transform mode switch (`SQL` vs `dbt`).
- Add quality gate task that can fail the DAG.

### Week 7
- Expand observability: runtime metrics and error buckets.
- Add performance baselines for batch size and warehouse sizing.
- Start backfill playbooks for historical months.

### Week 8
- Add burst simulation harness and stability tests.
- Measure dedup precision under duplicate/out-of-order input.
- Tune retry behavior and load concurrency.

## Phase 3: Productization (Weeks 9-12)

### Week 9
- Upgrade skill extraction with contextual signals:
  - required skills
  - optional skills
  - negated skills
- Establish evaluation set for extraction quality.

### Week 10
- Expand analytics with segmentation:
  - location bands
  - company cohorts
  - posting recency windows
- Introduce trend interpretation notes for stakeholders.

### Week 11
- Harden deployment workflow (dev/prod configs, CI checks).
- Add schema change management and rollback guidance.
- Conduct end-to-end failure drills.

### Week 12
- Final verification and documentation handoff.
- Publish dashboard MVP and query catalog.
- Produce final architecture review and next-quarter backlog.

## Cross-Cutting Workstreams
- Security: least-privilege roles and secret handling.
- Cost: warehouse auto-suspend and query profiling.
- Data quality: threshold governance and incident response.
- Documentation: keep runbooks current with pipeline changes.

## Exit Criteria
- Daily or 6-hour runs complete reliably with alerts.
- Data quality checks enforced on every production run.
- Trend marts refresh within target latency windows.
- Team can replay/backfill without manual SQL surgery.
