from __future__ import annotations

import hashlib
import re

SPACE_RE = re.compile(r"\s+")


def normalize_field(value: str | None) -> str:
    if not value:
        return ""
    lowered = value.lower().strip()
    return SPACE_RE.sub(" ", lowered)


def fingerprint_job(
    title: str | None,
    company: str | None,
    location: str | None,
    description: str | None,
    posted_date: str | None,
) -> str:
    stable = "|".join(
        [
            normalize_field(title),
            normalize_field(company),
            normalize_field(location),
            normalize_field(description),
            normalize_field(posted_date),
        ]
    )
    return hashlib.sha256(stable.encode("utf-8")).hexdigest()


def build_job_pk(source: str, job_id: str | None, fallback_fingerprint: str) -> str:
    if job_id and job_id.strip():
        return f"{source}:{job_id.strip()}"
    return f"{source}:fp:{fallback_fingerprint}"
