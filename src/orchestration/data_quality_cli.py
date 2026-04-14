from __future__ import annotations

from dotenv import load_dotenv

from src.orchestration.data_quality_checks import evaluate_data_quality


def main() -> None:
    load_dotenv()
    results = evaluate_data_quality()
    for key, value in results.items():
        print(f"{key}={value}")


if __name__ == "__main__":
    main()
