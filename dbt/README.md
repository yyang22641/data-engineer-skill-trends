# dbt Layer

This folder contains the transformation project for `RAW -> CLEAN -> ANALYTICS`.

In this repository, dbt is optional. The primary working path uses SQL transforms and Snowflake audit tables, while dbt remains available as an alternate transformation layer.

## Model Graph
- `staging`: parse raw `VARIANT` records into typed columns.
- `intermediate`: keying, dedup, and latest-state canonical model.
- `marts`: skill frequency, co-occurrence, and trend summary.
- `snapshots`: optional SCD2-like history (`job_postings_history`).

## Setup
1. Install dbt packages:
```bash
cd dbt
dbt deps
```
2. Configure profile using `profiles.yml.example`.
3. Run seed + models + tests:
```bash
dbt seed
dbt run
dbt test
```
4. Optional history snapshot:
```bash
dbt snapshot
```
