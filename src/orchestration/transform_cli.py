from __future__ import annotations

import argparse

from dotenv import load_dotenv

from src.orchestration.transform_audit_runner import run_merge_with_audit


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run RAW->CLEAN merge and write transform audit rows.")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dag-id", required=True)
    parser.add_argument("--partition-date", default="")
    return parser.parse_args()


def main() -> None:
    load_dotenv()
    args = parse_args()
    result = run_merge_with_audit(
        run_id=args.run_id,
        dag_id=args.dag_id,
        partition_date=args.partition_date or None,
    )
    print(
        "transform_status="
        f"{result.status} source_rows={result.source_rows} deduped_rows={result.deduped_rows} "
        f"inserted_rows={result.inserted_rows} updated_rows={result.updated_rows}"
    )


if __name__ == "__main__":
    main()
