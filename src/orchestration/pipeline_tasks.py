from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from src.load.snowflake_connection import connect_from_env


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _run_command(cmd: list[str], cwd: Path | None = None) -> None:
    proc = subprocess.run(cmd, cwd=str(cwd) if cwd else None, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"Command failed ({proc.returncode}): {' '.join(cmd)}")


def collect_jobs(max_pages: int = 5) -> None:
    load_dotenv()
    cmd = ["python", "-m", "src.ingest.collector", "--max-pages", str(max_pages)]
    _run_command(cmd, cwd=_repo_root())


def load_raw_to_snowflake(
    input_dir: str = "data/raw",
    stage: str = "@raw.job_postings_stage",
    stage_prefix: str = "jobs/us",
) -> None:
    load_dotenv()
    cmd = [
        "python",
        "-m",
        "src.load.snowflake_loader",
        "--input-dir",
        input_dir,
        "--stage",
        stage,
        "--stage-prefix",
        stage_prefix,
    ]
    _run_command(cmd, cwd=_repo_root())


def _connect_snowflake():
    load_dotenv()
    return connect_from_env()


def run_sql_file(sql_path: str) -> None:
    path = Path(sql_path)
    if not path.is_absolute():
        path = _repo_root() / path
    if not path.exists():
        raise FileNotFoundError(f"SQL file not found: {path}")

    sql = path.read_text(encoding="utf-8")
    with _connect_snowflake() as conn:
        conn.execute_string(sql)


def run_dbt_build(select: str | None = None) -> None:
    load_dotenv()
    dbt_dir = _repo_root() / "dbt"

    _run_command(["dbt", "deps"], cwd=dbt_dir)
    _run_command(["dbt", "seed"], cwd=dbt_dir)

    run_cmd = ["dbt", "run"]
    test_cmd = ["dbt", "test"]
    if select:
        run_cmd += ["--select", select]
        test_cmd += ["--select", select]

    _run_command(run_cmd, cwd=dbt_dir)
    _run_command(test_cmd, cwd=dbt_dir)


def run_data_quality_checks() -> dict[str, Any]:
    checks = {
        "dup_job_pk": """
            select count(*)
            from (
              select job_pk, count(*) c
              from clean.job_postings
              group by 1
              having count(*) > 1
            )
        """,
        "missing_required": """
            select count(*)
            from clean.job_postings
            where job_pk is null
               or source is null
               or title is null
               or company is null
               or description_text is null
        """,
        "skill_coverage_pct": """
            select round(100.0 * avg(case when array_size(skills_array) > 0 then 1 else 0 end), 2)
            from clean.job_postings
        """,
        "high_negation_rows_pct": """
            select round(
              100.0 * avg(
                case
                  when array_size(all_detected_skills_array) > 0
                   and array_size(negated_skills_array) > array_size(all_detected_skills_array) / 2
                  then 1 else 0
                end
              ),
              2
            )
            from clean.job_postings
        """,
    }

    results: dict[str, Any] = {}
    with _connect_snowflake() as conn:
        with conn.cursor() as cur:
            for name, query in checks.items():
                cur.execute(query)
                results[name] = cur.fetchone()[0]

    if results["dup_job_pk"] > 0:
        raise ValueError(f"Quality check failed: dup_job_pk={results['dup_job_pk']}")
    if results["missing_required"] > 0:
        raise ValueError(f"Quality check failed: missing_required={results['missing_required']}")
    if results["skill_coverage_pct"] is not None and results["skill_coverage_pct"] < 50:
        raise ValueError(f"Quality check failed: skill_coverage_pct={results['skill_coverage_pct']}")
    if results["high_negation_rows_pct"] is not None and results["high_negation_rows_pct"] > 10:
        raise ValueError(
            "Quality check failed: "
            f"high_negation_rows_pct={results['high_negation_rows_pct']}"
        )

    return results
