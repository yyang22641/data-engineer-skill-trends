from __future__ import annotations

from typing import Any

from src.load.snowflake_connection import connect_from_env


def evaluate_data_quality() -> dict[str, Any]:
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
    with connect_from_env() as conn:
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
