from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path


def read_rows(input_dir: Path) -> list[dict]:
    rows = []
    for fp in sorted(input_dir.rglob("*.jsonl")):
        with fp.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                rows.append(json.loads(line))
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Profile local JSONL data before loading to warehouse.")
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--top-n", type=int, default=20)
    args = parser.parse_args()

    input_dir = Path(args.input_dir)
    rows = read_rows(input_dir)

    skills = Counter()
    optional_skills = Counter()
    negated_skills = Counter()
    companies = Counter()
    for row in rows:
        for s in row.get("skills_array", []):
            skills[s] += 1
        for s in row.get("optional_skills_array", []):
            optional_skills[s] += 1
        for s in row.get("negated_skills_array", []):
            negated_skills[s] += 1
        company = row.get("company", "")
        if company:
            companies[company] += 1

    print(f"rows={len(rows)}")
    print("top_required_skills:")
    for skill, cnt in skills.most_common(args.top_n):
        print(f"  {skill}: {cnt}")

    print("top_optional_skills:")
    for skill, cnt in optional_skills.most_common(args.top_n):
        print(f"  {skill}: {cnt}")

    print("top_negated_skills:")
    for skill, cnt in negated_skills.most_common(args.top_n):
        print(f"  {skill}: {cnt}")

    print("top_companies:")
    for company, cnt in companies.most_common(args.top_n):
        print(f"  {company}: {cnt}")


if __name__ == "__main__":
    main()
