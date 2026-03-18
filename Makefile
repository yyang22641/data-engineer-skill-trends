PY=python

.PHONY: install install-orchestration collect simulate profile load dashboard test dbt-deps dbt-seed dbt-run dbt-test dbt-build conn-test conn-test-strict

install:
	$(PY) -m venv .venv
	. .venv/bin/activate && pip install -r requirements.txt

install-orchestration:
	. .venv/bin/activate && pip install -r requirements-orchestration.txt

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
