from __future__ import annotations

import argparse
import json
import os
import shutil
import string
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from random import choices
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dotenv import load_dotenv
from src.load.snowflake_connection import (
    connect_from_env,
    get_missing_required_env_vars,
    infer_auth_mode_from_env,
    SnowflakeConnectionConfig,
)

try:
    import snowflake.connector
    from snowflake.connector.errors import ProgrammingError
except Exception:  # pragma: no cover - defensive import guard
    snowflake = None
    ProgrammingError = Exception


PASS = "PASS"
FAIL = "FAIL"
WARN = "WARN"
SKIP = "SKIP"


@dataclass
class CheckResult:
    name: str
    status: str
    details: str = ""
    error: str = ""
    duration_ms: int = 0


class SkipCheck(Exception):
    pass


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def make_suffix(length: int = 6) -> str:
    alphabet = string.ascii_lowercase + string.digits
    return "".join(choices(alphabet, k=length))


def make_object_name(prefix: str) -> str:
    ts = now_utc().strftime("%Y%m%d%H%M%S")
    return f"{prefix}_{ts}_{make_suffix()}".upper()


def run_check(name: str, fn) -> CheckResult:
    start = time.perf_counter()
    try:
        out = fn()
        if isinstance(out, CheckResult):
            result = out
        else:
            result = CheckResult(name=name, status=PASS, details=str(out) if out else "OK")
    except SkipCheck as exc:
        result = CheckResult(name=name, status=SKIP, details=str(exc))
    except Exception as exc:
        result = CheckResult(name=name, status=FAIL, error=_with_auth_hint(str(exc)), details="Check failed")
    result.duration_ms = int((time.perf_counter() - start) * 1000)
    if not result.name:
        result.name = name
    return result


def ensure_env_loaded(repo_root: Path) -> None:
    env_file = repo_root / ".env"
    if env_file.exists():
        load_dotenv(env_file)
    else:
        load_dotenv()


def check_required_env_vars() -> CheckResult:
    auth_label = infer_auth_mode_from_env()
    missing = get_missing_required_env_vars(auth_label)

    if auth_label == "key_pair":
        key_path = SnowflakeConnectionConfig.from_env().private_key_path
        if not key_path:
            missing.append("SNOWFLAKE_PRIVATE_KEY_PATH")
        elif not Path(key_path).exists():
            return CheckResult(
                name="env.required_vars",
                status=FAIL,
                details="Key-pair auth is configured, but the private key file does not exist",
                error=key_path,
            )

    if missing:
        return CheckResult(
            name="env.required_vars",
            status=FAIL,
            details=f"Missing required environment variables for auth_mode={auth_label}",
            error=", ".join(missing),
        )

    optional = [
        "SNOWFLAKE_ROLE",
        "DBT_PROFILES_DIR",
        "SNOWFLAKE_STAGE",
        "SNOWFLAKE_STAGE_PREFIX",
    ]
    if auth_label not in {"programmatic_access_token", "key_pair"}:
        optional.append("SNOWFLAKE_AUTHENTICATOR")
    if auth_label == "username_password_mfa":
        optional.append("SNOWFLAKE_MFA_PASSCODE")
    missing_optional = [k for k in optional if not os.getenv(k)]
    if missing_optional:
        return CheckResult(
            name="env.required_vars",
            status=WARN,
            details=f"Required vars are set for auth_mode={auth_label}; some optional vars are missing",
            error=", ".join(missing_optional),
        )

    return CheckResult(
        name="env.required_vars",
        status=PASS,
        details=f"Required and optional env vars are set for auth_mode={auth_label}",
    )


def build_sf_connect_kwargs() -> dict[str, Any]:
    cfg = SnowflakeConnectionConfig.from_env()
    kwargs = cfg.connect_kwargs()
    kwargs.update(
        {
            "autocommit": True,
            "login_timeout": 20,
            "network_timeout": 60,
        }
    )
    return kwargs


def connect_snowflake():
    if snowflake is None:
        raise RuntimeError("snowflake-connector-python is not installed")
    return connect_from_env(
        autocommit=True,
        login_timeout=20,
        network_timeout=60,
    )


def _with_auth_hint(message: str) -> str:
    if "none of your current MFA methods are supported for programmatic authentication" in message:
        return (
            message
            + " Hint: your account currently appears to have only passkey/WebAuthn-style MFA. "
            + "For Python/dbt, add a TOTP or Duo-style MFA method, or switch to "
            + "SNOWFLAKE_AUTHENTICATOR=externalbrowser if your school account allows browser-based login."
        )
    if "network policy" in message.lower():
        return (
            message
            + " Hint: Snowflake PATs require an active network policy, or the token must be granted "
            + "temporary access during generation."
        )
    if "jwt token is invalid" in message.lower() or "jwt token" in message.lower():
        return (
            message
            + " Hint: for key-pair auth, confirm the private key matches the public key registered on the user, "
            + "and verify the key file passphrase is correct."
        )
    return message


def check_snowflake_connectivity() -> CheckResult:
    with connect_snowflake() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                select
                  current_account(),
                  current_region(),
                  current_user(),
                  current_role(),
                  current_warehouse(),
                  current_database(),
                  current_schema(),
                  current_version()
                """
            )
            row = cur.fetchone()

    details = (
        "account={0}, region={1}, user={2}, role={3}, warehouse={4}, database={5}, schema={6}, version={7}"
    ).format(*row)
    return CheckResult(name="snowflake.connectivity", status=PASS, details=details)


def check_context_usage() -> CheckResult:
    warehouse = os.environ["SNOWFLAKE_WAREHOUSE"]
    database = os.environ["SNOWFLAKE_DATABASE"]
    schema = os.environ["SNOWFLAKE_SCHEMA"]

    with connect_snowflake() as conn:
        with conn.cursor() as cur:
            cur.execute(f"use warehouse {warehouse}")
            cur.execute(f"use database {database}")
            cur.execute(f"use schema {schema}")
            cur.execute("select current_warehouse(), current_database(), current_schema()")
            row = cur.fetchone()

    details = f"warehouse={row[0]}, database={row[1]}, schema={row[2]}"
    return CheckResult(name="snowflake.context_use", status=PASS, details=details)


def _run_sql(cur, sql: str) -> None:
    cur.execute(sql)


def _probe_sql_capability(name: str, statements: list[str], cleanup: list[str] | None = None) -> CheckResult:
    cleanup = cleanup or []
    try:
        with connect_snowflake() as conn:
            with conn.cursor() as cur:
                for statement in statements:
                    _run_sql(cur, statement)
                for drop_sql in cleanup:
                    try:
                        _run_sql(cur, drop_sql)
                    except Exception:
                        pass
        return CheckResult(name=name, status=PASS, details="Available")
    except ProgrammingError as exc:
        return CheckResult(name=name, status=FAIL, details="Not available", error=_with_auth_hint(str(exc)))
    except Exception as exc:
        return CheckResult(name=name, status=FAIL, details="Probe error", error=_with_auth_hint(str(exc)))


def probe_capabilities() -> list[CheckResult]:
    database = os.environ["SNOWFLAKE_DATABASE"]
    schema = os.environ["SNOWFLAKE_SCHEMA"]
    warehouse = os.environ["SNOWFLAKE_WAREHOUSE"]

    table_name = make_object_name("CONNTEST_TBL")
    sandbox_schema_name = make_object_name("CONNTEST_SCHEMA")
    view_name = make_object_name("CONNTEST_VIEW")
    ff_name = make_object_name("CONNTEST_FF")
    stage_name = make_object_name("CONNTEST_STAGE")
    proc_name = make_object_name("CONNTEST_PROC")
    stream_table_name = make_object_name("CONNTEST_STREAM_TBL")
    stream_name = make_object_name("CONNTEST_STREAM")
    task_name = make_object_name("CONNTEST_TASK")

    fq_table = f"{database}.{schema}.{table_name}"
    fq_sandbox_schema = f"{database}.{sandbox_schema_name}"
    fq_view = f"{database}.{schema}.{view_name}"
    fq_ff = f"{database}.{schema}.{ff_name}"
    fq_stage = f"{database}.{schema}.{stage_name}"
    fq_proc = f"{database}.{schema}.{proc_name}"
    fq_stream_table = f"{database}.{schema}.{stream_table_name}"
    fq_stream = f"{database}.{schema}.{stream_name}"
    fq_task = f"{database}.{schema}.{task_name}"

    results: list[CheckResult] = []

    results.append(
        _probe_sql_capability(
            "capability.create_schema",
            statements=[f"create schema {fq_sandbox_schema}", f"show schemas like '{sandbox_schema_name}' in database {database}"],
            cleanup=[f"drop schema if exists {fq_sandbox_schema}"],
        )
    )

    results.append(
        _probe_sql_capability(
            "capability.create_table",
            statements=[
                f"create temporary table {fq_table} (id int)",
                f"insert into {fq_table}(id) values (1)",
                f"select count(*) from {fq_table}",
            ],
            cleanup=[f"drop table if exists {fq_table}"],
        )
    )

    results.append(
        _probe_sql_capability(
            "capability.create_view",
            statements=[
                f"create or replace view {fq_view} as select 1 as c",
                f"select c from {fq_view}",
            ],
            cleanup=[f"drop view if exists {fq_view}"],
        )
    )

    results.append(
        _probe_sql_capability(
            "capability.create_file_format",
            statements=[f"create file format {fq_ff} type = 'JSON'"],
            cleanup=[f"drop file format if exists {fq_ff}"],
        )
    )

    results.append(
        _probe_sql_capability(
            "capability.create_stage",
            statements=[f"create stage {fq_stage}", f"list @{fq_stage}"],
            cleanup=[f"drop stage if exists {fq_stage}"],
        )
    )

    results.append(
        _probe_sql_capability(
            "capability.create_procedure",
            statements=[
                f"""
                create or replace procedure {fq_proc}()
                returns string
                language sql
                as
                $$
                begin
                    return 'OK';
                end;
                $$
                """,
                f"call {fq_proc}()",
            ],
            cleanup=[f"drop procedure if exists {fq_proc}()"],
        )
    )

    table_probe = _probe_sql_capability(
        "capability.create_stream",
        statements=[
            f"create table {fq_stream_table} (id int)",
            f"create stream {fq_stream} on table {fq_stream_table}",
            f"select * from {fq_stream}",
        ],
        cleanup=[f"drop stream if exists {fq_stream}", f"drop table if exists {fq_stream_table}"],
    )
    results.append(table_probe)

    results.append(
        _probe_sql_capability(
            "capability.create_task",
            statements=[
                (
                    f"create or replace task {fq_task} "
                    f"warehouse = {warehouse} "
                    "schedule = 'USING CRON 0 3 * * * UTC' "
                    "as select 1"
                ),
                f"show tasks like '{task_name}' in schema {database}.{schema}",
            ],
            cleanup=[f"drop task if exists {fq_task}"],
        )
    )

    return results


def _run_subprocess(cmd: list[str], cwd: Path | None = None, timeout_sec: int = 120) -> tuple[int, str]:
    proc = subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        capture_output=True,
        text=True,
        timeout=timeout_sec,
        check=False,
    )
    output = (proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")
    return proc.returncode, output.strip()


def check_dbt_cli() -> CheckResult:
    if shutil.which("dbt") is None:
        return CheckResult(
            name="dbt.cli_installed",
            status=FAIL,
            details="dbt command not found",
            error="Install with: pip install -r requirements-orchestration.txt",
        )

    code, output = _run_subprocess(["dbt", "--version"], timeout_sec=30)
    if code != 0:
        return CheckResult(name="dbt.cli_installed", status=FAIL, details="dbt --version failed", error=output)

    first_line = output.splitlines()[0] if output else "dbt available"
    return CheckResult(name="dbt.cli_installed", status=PASS, details=first_line)


def check_dbt_project_files(repo_root: Path, profiles_dir: Path, project_dir: Path) -> CheckResult:
    missing: list[str] = []
    if not project_dir.exists():
        missing.append(str(project_dir))
    if not (project_dir / "dbt_project.yml").exists():
        missing.append(str(project_dir / "dbt_project.yml"))
    if not profiles_dir.exists():
        missing.append(str(profiles_dir))
    if not (profiles_dir / "profiles.yml").exists():
        missing.append(str(profiles_dir / "profiles.yml"))

    if missing:
        return CheckResult(
            name="dbt.project_files",
            status=FAIL,
            details="dbt project/profile files missing",
            error=", ".join(missing),
        )

    return CheckResult(
        name="dbt.project_files",
        status=PASS,
        details=f"project_dir={project_dir.relative_to(repo_root)}, profiles_dir={profiles_dir.relative_to(repo_root)}",
    )


def check_dbt_debug(project_dir: Path, profiles_dir: Path, timeout_sec: int) -> CheckResult:
    if shutil.which("dbt") is None:
        return CheckResult(name="dbt.debug", status=SKIP, details="dbt command not installed")

    cmd = [
        "dbt",
        "debug",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(profiles_dir),
    ]
    code, output = _run_subprocess(cmd, cwd=project_dir, timeout_sec=timeout_sec)
    tail_lines = "\n".join(output.splitlines()[-12:]) if output else ""

    if code != 0:
        return CheckResult(name="dbt.debug", status=FAIL, details="dbt debug failed", error=tail_lines)

    return CheckResult(name="dbt.debug", status=PASS, details="dbt debug passed")


def summarize(results: list[CheckResult]) -> dict[str, int]:
    summary: dict[str, int] = {PASS: 0, FAIL: 0, WARN: 0, SKIP: 0}
    for result in results:
        summary[result.status] = summary.get(result.status, 0) + 1
    return summary


def print_results(results: list[CheckResult], summary: dict[str, int], report_path: Path) -> None:
    print("\n=== Snowflake and dbt Environment Checks ===")
    print(f"Report: {report_path}")
    print("-" * 88)

    for result in results:
        header = f"[{result.status:<4}] {result.name:<32} ({result.duration_ms:>5} ms)"
        print(header)
        if result.details:
            print(f"       details: {result.details}")
        if result.error:
            print(f"       error:   {result.error}")

    print("-" * 88)
    print(
        "Summary: "
        + ", ".join([f"{k}={v}" for k, v in summary.items()])
    )


def write_report(repo_root: Path, results: list[CheckResult], summary: dict[str, int], json_out: str | None) -> Path:
    timestamp = now_utc().strftime("%Y%m%dT%H%M%SZ")
    if json_out:
        path = Path(json_out)
        if not path.is_absolute():
            path = repo_root / path
    else:
        path = repo_root / "connection_tests" / "reports" / f"connection_report_{timestamp}.json"

    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at_utc": now_utc().isoformat(),
        "python_version": sys.version,
        "results": [asdict(r) for r in results],
        "summary": summary,
    }
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Probe Snowflake account permissions and dbt environment health.")
    parser.add_argument("--skip-capabilities", action="store_true", help="Skip CREATE capability probes.")
    parser.add_argument("--skip-dbt", action="store_true", help="Skip dbt checks.")
    parser.add_argument("--json-out", type=str, default="", help="Optional path for JSON report output.")
    parser.add_argument("--dbt-timeout-sec", type=int, default=180, help="Timeout for dbt debug command.")
    parser.add_argument("--strict", action="store_true", help="Exit with code 1 when any FAIL exists.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    repo_root = Path(__file__).resolve().parents[1]
    ensure_env_loaded(repo_root)

    results: list[CheckResult] = []

    env_check = run_check("env.required_vars", check_required_env_vars)
    results.append(env_check)

    snowflake_ready = env_check.status in {PASS, WARN}

    if snowflake_ready:
        results.append(run_check("snowflake.connectivity", check_snowflake_connectivity))
        results.append(run_check("snowflake.context_use", check_context_usage))

        if not args.skip_capabilities:
            results.extend(probe_capabilities())
        else:
            results.append(CheckResult(name="capability.probes", status=SKIP, details="Skipped by flag"))
    else:
        results.append(CheckResult(name="snowflake.connectivity", status=SKIP, details="Skipped: missing env vars"))
        results.append(CheckResult(name="snowflake.context_use", status=SKIP, details="Skipped: missing env vars"))
        if not args.skip_capabilities:
            results.append(CheckResult(name="capability.probes", status=SKIP, details="Skipped: missing env vars"))
        else:
            results.append(CheckResult(name="capability.probes", status=SKIP, details="Skipped by flag"))

    if not args.skip_dbt:
        profiles_dir_value = os.getenv("DBT_PROFILES_DIR", str(repo_root / "dbt"))
        profiles_dir = Path(profiles_dir_value)
        if not profiles_dir.is_absolute():
            profiles_dir = repo_root / profiles_dir
        project_dir = repo_root / "dbt"

        results.append(run_check("dbt.cli_installed", check_dbt_cli))
        results.append(run_check("dbt.project_files", lambda: check_dbt_project_files(repo_root, profiles_dir, project_dir)))
        results.append(run_check("dbt.debug", lambda: check_dbt_debug(project_dir, profiles_dir, args.dbt_timeout_sec)))
    else:
        results.append(CheckResult(name="dbt.checks", status=SKIP, details="Skipped by flag"))

    summary = summarize(results)
    report_path = write_report(repo_root, results, summary, args.json_out or None)
    print_results(results, summary, report_path)

    if args.strict and summary.get(FAIL, 0) > 0:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
