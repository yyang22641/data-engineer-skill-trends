from __future__ import annotations

import argparse
from pathlib import Path

from dotenv import load_dotenv
from snowflake.connector.errors import ProgrammingError

from src.load.snowflake_connection import connect_from_env
from src.orchestration.pipeline_tasks import render_sql_template


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Render SQL templates with env vars and execute them in Snowflake.")
    parser.add_argument("sql_files", nargs="+", help="One or more SQL files to execute in order.")
    return parser.parse_args()


def main() -> None:
    load_dotenv()
    args = parse_args()

    with connect_from_env() as conn:
        for sql_file in args.sql_files:
            path = Path(sql_file)
            if not path.is_absolute():
                path = Path.cwd() / path
            if not path.exists():
                raise FileNotFoundError(f"SQL file not found: {path}")
            sql = render_sql_template(path.read_text(encoding="utf-8"))
            try:
                conn.execute_string(sql)
            except ProgrammingError as exc:
                if "Empty SQL statement" not in str(exc):
                    raise
            print(f"Executed {path}")


if __name__ == "__main__":
    main()
