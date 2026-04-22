from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path
from typing import Any

from dotenv import load_dotenv


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _run_command(cmd: list[str], cwd: Path | None = None) -> None:
    proc = subprocess.run(cmd, cwd=str(cwd) if cwd else None, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"Command failed ({proc.returncode}): {' '.join(cmd)}")


def collect_jobs(max_pages: int = 5, run_date: str | None = None, disable_mock: bool = False) -> None:
    load_dotenv()
    cmd = ["python", "-m", "src.ingest.collector", "--max-pages", str(max_pages)]
    if run_date:
        cmd += ["--run-date", run_date]
    if disable_mock:
        cmd.append("--disable-mock")
    _run_command(cmd, cwd=_repo_root())


def load_raw_to_snowflake(
    input_dir: str = "data/raw",
    stage: str = "@raw.job_postings_stage",
    stage_prefix: str = "jobs/us",
    run_date: str | None = None,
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
    if run_date:
        cmd += ["--run-date", run_date]
    _run_command(cmd, cwd=_repo_root())


def render_sql_template(sql: str) -> str:
    pattern = re.compile(r"\{\{\s*([A-Z0-9_]+)\s*\}\}")

    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        value = os.getenv(name)
        if value is None:
            raise KeyError(f"Missing env var for SQL template: {name}")
        return value

    return pattern.sub(replace, sql)


def run_sql_file(sql_path: str) -> None:
    path = Path(sql_path)
    if not path.is_absolute():
        path = _repo_root() / path
    if not path.exists():
        raise FileNotFoundError(f"SQL file not found: {path}")
    load_dotenv()
    cmd = ["python", "-m", "src.load.sql_runner", str(path)]
    _run_command(cmd, cwd=_repo_root())


def run_transform_with_audit(run_id: str, dag_id: str, partition_date: str | None = None) -> dict[str, Any]:
    load_dotenv()
    cmd = [
        "python",
        "-m",
        "src.orchestration.transform_cli",
        "--run-id",
        run_id,
        "--dag-id",
        dag_id,
    ]
    if partition_date:
        cmd += ["--partition-date", partition_date]
    _run_command(cmd, cwd=_repo_root())
    return {"status": "success"}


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


def run_data_quality_checks(run_id: str, dag_id: str, partition_date: str | None = None) -> dict[str, Any]:
    load_dotenv()
    cmd = [
        "python",
        "-m",
        "src.orchestration.data_quality_cli",
        "--run-id",
        run_id,
        "--dag-id",
        dag_id,
    ]
    if partition_date:
        cmd += ["--partition-date", partition_date]
    _run_command(cmd, cwd=_repo_root())
    return {"status": "passed"}
