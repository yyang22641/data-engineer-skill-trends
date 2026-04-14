from __future__ import annotations

import json
import os
from pathlib import Path

from dotenv import load_dotenv

from src.load.snowflake_connection import connect_from_env

MOCK_SOURCES = {"job_api", "example_api"}
DEFAULT_RAW_DIR = Path("data/raw")


def file_is_mock_jsonl(path: Path) -> bool:
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            payload = json.loads(line)
            source = str(payload.get("source", "")).strip()
            return source in MOCK_SOURCES
    return False


def cleanup_local_files(raw_dir: Path) -> list[Path]:
    removed: list[Path] = []
    for path in sorted(raw_dir.rglob("*.jsonl")):
        if file_is_mock_jsonl(path):
            path.unlink()
            removed.append(path)

    for directory in sorted(raw_dir.rglob("*"), reverse=True):
        if directory.is_dir():
            try:
                directory.rmdir()
            except OSError:
                pass

    return removed


def cleanup_snowflake(removed_files: list[Path], raw_dir: Path) -> int:
    stage = os.getenv("SNOWFLAKE_STAGE", "@raw.job_postings_stage").strip()
    with connect_from_env() as conn:
        with conn.cursor() as cur:
            cur.execute("select count(*) from raw.job_postings where source in ('job_api', 'example_api')")
            deleted_rows = int(cur.fetchone()[0])
            cur.execute("delete from raw.job_postings where source in ('job_api', 'example_api')")
            for path in removed_files:
                rel = path.relative_to(raw_dir).as_posix()
                cur.execute(f"remove {stage}/{rel}")
    return deleted_rows


def main() -> None:
    load_dotenv()
    raw_dir = DEFAULT_RAW_DIR
    removed = cleanup_local_files(raw_dir)
    deleted_rows = cleanup_snowflake(removed, raw_dir)

    print(f"Removed {len(removed)} local mock JSONL file(s).")
    for path in removed:
        print(f"  - {path}")
    print(f"Deleted {deleted_rows} mock row(s) from Snowflake raw.job_postings.")


if __name__ == "__main__":
    main()
