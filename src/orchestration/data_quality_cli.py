from __future__ import annotations

import argparse

from dotenv import load_dotenv

from src.orchestration.data_quality_checks import evaluate_data_quality


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run data quality checks and write results into Snowflake.")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dag-id", required=True)
    parser.add_argument("--partition-date", default="")
    return parser.parse_args()


def main() -> None:
    load_dotenv()
    args = parse_args()
    results = evaluate_data_quality(
        run_id=args.run_id,
        dag_id=args.dag_id,
        partition_date=args.partition_date or None,
    )
    print(f"overall_status={results['overall_status']}")
    for name, payload in results["checks"].items():
        print(
            f"check={name} value={payload['value']} "
            f"passed={payload['passed']} threshold={payload['threshold_rule']}"
        )


if __name__ == "__main__":
    main()
