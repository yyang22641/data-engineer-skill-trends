from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any

from src.load.snowflake_connection import connect_from_env


@dataclass(frozen=True)
class QualityCheck:
    name: str
    query: str
    threshold_rule: str
    comparator: str
    threshold_value: float
    severity: str = "error"
    notes: str = ""


CHECKS = [
    QualityCheck(
        name="dup_job_pk",
        query="""
            select count(*)
            from (
              select job_pk, count(*) c
              from clean.job_postings
              group by 1
              having count(*) > 1
            )
        """,
        threshold_rule="== 0",
        comparator="eq",
        threshold_value=0,
        notes="job_pk must be unique in clean.job_postings",
    ),
    QualityCheck(
        name="missing_required",
        query="""
            select count(*)
            from clean.job_postings
            where job_pk is null
               or source is null
               or title is null
               or company is null
               or description_text is null
        """,
        threshold_rule="== 0",
        comparator="eq",
        threshold_value=0,
        notes="critical structured fields must be populated",
    ),
    QualityCheck(
        name="skill_coverage_pct",
        query="""
            select round(100.0 * avg(case when array_size(skills_array) > 0 then 1 else 0 end), 2)
            from clean.job_postings
        """,
        threshold_rule=">= 20",
        comparator="gte",
        threshold_value=20,
        notes="required-skill coverage should remain above a practical baseline for the current dictionary",
    ),
    QualityCheck(
        name="high_negation_rows_pct",
        query="""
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
        threshold_rule="<= 10",
        comparator="lte",
        threshold_value=10,
        notes="negated-skill-heavy rows should remain a small minority",
    ),
]


def _to_number(value: Any) -> float:
    if value is None:
        return 0.0
    return float(value)


def _passes(check: QualityCheck, value: Any) -> bool:
    number = _to_number(value)
    if check.comparator == "eq":
        return number == check.threshold_value
    if check.comparator == "gte":
        return number >= check.threshold_value
    if check.comparator == "lte":
        return number <= check.threshold_value
    raise ValueError(f"Unsupported comparator: {check.comparator}")


def _insert_quality_audit(
    cursor,
    *,
    dag_id: str,
    run_id: str,
    partition_date: date | None,
    checked_ts: datetime,
    check_name: str,
    check_value: float,
    threshold_rule: str,
    passed: bool,
    severity: str,
    notes: str,
) -> None:
    cursor.execute(
        """
        insert into clean.data_quality_audit (
          dag_id,
          run_id,
          partition_date,
          checked_ts,
          check_name,
          check_value,
          threshold_rule,
          passed,
          severity,
          notes
        )
        values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            dag_id,
            run_id,
            partition_date,
            checked_ts,
            check_name,
            check_value,
            threshold_rule,
            passed,
            severity,
            notes,
        ),
    )


def _update_transform_audit_dq_status(cursor, *, run_id: str, dag_id: str, dq_status: str) -> None:
    cursor.execute(
        """
        update clean.transform_audit
        set dq_status = %s
        where run_id = %s and dag_id = %s
        """,
        (dq_status, run_id, dag_id),
    )


def evaluate_data_quality(
    *,
    run_id: str,
    dag_id: str,
    partition_date: str | None = None,
) -> dict[str, Any]:
    partition = date.fromisoformat(partition_date) if partition_date else None
    checked_ts = datetime.now(timezone.utc).replace(tzinfo=None)
    results: dict[str, Any] = {"overall_status": "passed", "checks": {}}
    failed_checks: list[str] = []

    with connect_from_env() as conn:
        with conn.cursor() as cur:
            for check in CHECKS:
                cur.execute(check.query)
                raw_value = cur.fetchone()[0]
                numeric_value = _to_number(raw_value)
                passed = _passes(check, raw_value)
                results["checks"][check.name] = {
                    "value": numeric_value,
                    "passed": passed,
                    "threshold_rule": check.threshold_rule,
                    "severity": check.severity,
                }
                _insert_quality_audit(
                    cur,
                    dag_id=dag_id,
                    run_id=run_id,
                    partition_date=partition,
                    checked_ts=checked_ts,
                    check_name=check.name,
                    check_value=numeric_value,
                    threshold_rule=check.threshold_rule,
                    passed=passed,
                    severity=check.severity,
                    notes=check.notes,
                )
                if not passed:
                    failed_checks.append(f"{check.name}={numeric_value} ({check.threshold_rule})")

            dq_status = "passed" if not failed_checks else "failed"
            _update_transform_audit_dq_status(cur, run_id=run_id, dag_id=dag_id, dq_status=dq_status)

    if failed_checks:
        results["overall_status"] = "failed"
        raise ValueError(
            "Quality check failed: "
            + json.dumps({"failed_checks": failed_checks}, ensure_ascii=True)
        )

    return results
