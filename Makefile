PY=python

.PHONY: install install-orchestration sql-init sql-streams sql-streams-resume sql-transforms sql-audit-backfill sql-dashboard-views cleanup-mock collect simulate profile load dashboard airflow-standalone test dbt-deps dbt-seed dbt-run dbt-test dbt-build conn-test conn-test-strict

install:
	$(PY) -m venv .venv
	. .venv/bin/activate && pip install -r requirements.txt

install-orchestration:
	. .venv/bin/activate && pip install -r requirements-orchestration.txt

sql-init:
	$(PY) -m src.load.sql_runner \
		sql/ddl/01_schemas_and_stage.sql \
		sql/ddl/02_raw_tables.sql \
		sql/ddl/03_clean_tables.sql \
		sql/ddl/04_analytics_tables.sql \
		sql/ddl/07_dbt_support_schemas.sql \
		sql/ddl/08_audit_enhancements.sql

sql-streams:
	$(PY) -m src.load.sql_runner sql/ddl/05_streams_and_tasks.sql

sql-streams-resume:
	$(PY) -m src.load.sql_runner sql/ddl/05_streams_and_tasks_resume.sql

sql-transforms:
	$(PY) -m src.load.sql_runner \
		sql/transforms/refresh_skill_marts_sp.sql \
		sql/transforms/merge_raw_to_clean.sql \
		sql/analytics/build_skill_marts.sql

sql-audit-backfill:
	$(PY) -m src.load.sql_runner sql/transforms/backfill_ingestion_audit.sql

sql-dashboard-views:
	$(PY) -m src.load.sql_runner sql/analytics/build_dashboard_views.sql

cleanup-mock:
	$(PY) -m src.maintenance.cleanup_mock_data

collect:
	$(PY) -m src.ingest.collector

simulate:
	$(PY) -m src.ingest.burst_simulator --input-dir data/raw --output-dir data/raw_burst --multiplier 8 --dup-rate 0.25

profile:
	$(PY) -m src.analysis.local_profile --input-dir data/raw

load:
	$(PY) -m src.load.snowflake_loader --input-dir data/raw --stage @raw.job_postings_stage --stage-prefix jobs/us

dashboard:
	streamlit run src/analysis/dashboard.py

airflow-standalone:
	OBJC_DISABLE_INITIALIZE_FORK_SAFETY=$${OBJC_DISABLE_INITIALIZE_FORK_SAFETY:-YES} AIRFLOW_HOME=$(PWD)/airflow airflow standalone

test:
	pytest -q

dbt-deps:
	cd dbt && dbt deps

dbt-seed:
	cd dbt && dbt seed

dbt-run:
	cd dbt && dbt run

dbt-test:
	cd dbt && dbt test

dbt-build: dbt-deps dbt-seed dbt-run dbt-test

conn-test:
	$(PY) -m connection_tests.run_connection_checks

conn-test-strict:
	$(PY) -m connection_tests.run_connection_checks --strict
