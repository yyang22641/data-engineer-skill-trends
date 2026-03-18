from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

from src.load.snowflake_connection import connect_from_env


@dataclass
class SnowflakeConfig:
    account: str
    user: str
    password: str | None
    role: str
    warehouse: str
    database: str
    schema: str


def _normalize_stage(stage: str) -> str:
    stage = stage.strip()
    return stage if stage.startswith("@") else f"@{stage}"


def _normalize_path_part(value: str) -> str:
    return value.strip("/")


def _relative_stage_subpath(rel_path: Path, stage_prefix: str) -> str:
    rel = rel_path.as_posix()
    prefix = _normalize_path_part(stage_prefix)

    if rel.startswith(prefix + "/"):
        return rel[len(prefix) + 1 :]
    if rel == prefix:
        return ""
    return rel


def list_jsonl_files(input_dir: Path) -> list[Path]:
    return sorted(p for p in input_dir.rglob("*.jsonl") if p.is_file())


def connect(cfg: SnowflakeConfig):
    return connect_from_env(
        schema_override=cfg.schema,
        autocommit=True,
    )


def run_put(cursor, file_path: Path, stage: str, stage_prefix: str, input_dir: Path) -> None:
    rel = file_path.relative_to(input_dir)
    subpath = _relative_stage_subpath(rel, stage_prefix)
    target_prefix = _normalize_path_part(stage_prefix)

    if subpath:
        if target_prefix:
            target = f"{stage}/{target_prefix}/{subpath}"
        else:
            target = f"{stage}/{subpath}"
    else:
        target = f"{stage}/{target_prefix}" if target_prefix else stage

    sql = f"PUT 'file://{file_path.resolve().as_posix()}' {target} auto_compress=false overwrite=true"
    cursor.execute(sql)


def run_copy(cursor, stage: str, stage_prefix: str) -> None:
    prefix = _normalize_path_part(stage_prefix)
    from_path = f"{stage}/{prefix}" if prefix else stage

    sql = f"""
    copy into raw.job_postings (
      ingest_ts,
      source,
      job_id,
      raw_json,
      file_name,
      file_row_number
    )
    from (
      select
        current_timestamp()::timestamp_ntz as ingest_ts,
        coalesce($1:source::string, 'unknown') as source,
        $1:job_id::string as job_id,
        $1 as raw_json,
        metadata$filename as file_name,
        metadata$file_row_number as file_row_number
      from {from_path}
    )
    file_format = (format_name = raw.jsonl_format)
    pattern = '.*\\\\.jsonl'
    on_error = 'CONTINUE'
    """
    cursor.execute(sql)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Upload JSONL files to Snowflake stage and run COPY INTO raw table.")
    parser.add_argument("--input-dir", type=str, required=True)
    parser.add_argument("--stage", type=str, default=os.getenv("SNOWFLAKE_STAGE", "@raw.job_postings_stage"))
    parser.add_argument("--stage-prefix", type=str, default=os.getenv("SNOWFLAKE_STAGE_PREFIX", "jobs/us"))
    parser.add_argument("--skip-put", action="store_true", help="Skip PUT and only run COPY INTO.")
    parser.add_argument("--skip-copy", action="store_true", help="Skip COPY INTO.")
    return parser.parse_args()


def load_sf_config() -> SnowflakeConfig:
    return SnowflakeConfig(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        role=os.getenv("SNOWFLAKE_ROLE", "SYSADMIN"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "JOB_MARKET"),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
    )


def main() -> None:
    load_dotenv()
    args = parse_args()

    input_dir = Path(args.input_dir)
    if not input_dir.exists():
        raise FileNotFoundError(f"Input directory not found: {input_dir}")

    stage = _normalize_stage(args.stage)
    stage_prefix = _normalize_path_part(args.stage_prefix)

    files = list_jsonl_files(input_dir)
    if not files and not args.skip_put:
        print("No JSONL files found. Nothing to upload.")
        return

    sf_cfg = load_sf_config()

    with connect(sf_cfg) as conn:
        with conn.cursor() as cur:
            if not args.skip_put:
                for f in files:
                    run_put(cur, file_path=f, stage=stage, stage_prefix=stage_prefix, input_dir=input_dir)
                print(f"PUT completed for {len(files)} file(s).")

            if not args.skip_copy:
                run_copy(cur, stage=stage, stage_prefix=stage_prefix)
                print("COPY INTO raw.job_postings completed.")


if __name__ == "__main__":
    main()
