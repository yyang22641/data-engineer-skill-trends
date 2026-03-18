from __future__ import annotations

import argparse
import hashlib
import os
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from src.load.jsonl_writer import JsonlBatchWriter
from src.transform.skill_extractor import SkillExtractor


@dataclass
class CollectorConfig:
    api_url: str
    api_key: str
    query: str
    location: str
    page_size: int
    source_name: str
    output_dir: str
    batch_size: int
    run_date: date
    max_pages: int
    use_mock_if_empty: bool


class CollectorError(RuntimeError):
    pass


class JobCollector:
    def __init__(self, cfg: CollectorConfig, skill_extractor: SkillExtractor) -> None:
        self.cfg = cfg
        self.skill_extractor = skill_extractor

    @retry(
        reraise=True,
        retry=retry_if_exception_type((requests.RequestException, CollectorError)),
        wait=wait_exponential(multiplier=1, min=1, max=20),
        stop=stop_after_attempt(4),
    )
    def _fetch_page(self, page: int) -> list[dict[str, Any]]:
        headers = {}
        if self.cfg.api_key:
            headers["Authorization"] = f"Bearer {self.cfg.api_key}"

        params = {
            "query": self.cfg.query,
            "location": self.cfg.location,
            "page": page,
            "page_size": self.cfg.page_size,
        }

        resp = requests.get(self.cfg.api_url, headers=headers, params=params, timeout=30)
        if resp.status_code >= 400:
            raise CollectorError(f"API error {resp.status_code}: {resp.text[:300]}")

        payload = resp.json()
        if isinstance(payload, list):
            return payload
        if isinstance(payload, dict):
            records = payload.get("results") or payload.get("data") or payload.get("jobs")
            if isinstance(records, list):
                return records
        raise CollectorError("Unsupported API payload shape; expected list or dict with jobs/results/data")

    @staticmethod
    def _coalesce(record: dict[str, Any], *keys: str) -> str:
        for key in keys:
            value = record.get(key)
            if value is not None and str(value).strip() != "":
                return str(value).strip()
        return ""

    def _normalize(self, record: dict[str, Any]) -> dict[str, Any]:
        title = self._coalesce(record, "title", "job_title", "name")
        company = self._coalesce(record, "company", "company_name", "employer")
        location = self._coalesce(record, "location", "job_location", "city")
        description = self._coalesce(record, "description", "description_text", "snippet")
        posted_date = self._coalesce(record, "posted_date", "date_posted", "published_at")
        job_id = self._coalesce(record, "job_id", "id")
        skill_signals = self.skill_extractor.extract_with_signals(description)

        if not job_id:
            stable = "|".join([title.lower(), company.lower(), location.lower(), posted_date, description[:200].lower()])
            job_id = hashlib.sha256(stable.encode("utf-8")).hexdigest()[:24]

        normalized = {
            "source": self.cfg.source_name,
            "job_id": job_id,
            "title": title,
            "company": company,
            "location": location,
            "posted_date": posted_date,
            "description": description,
            "skills_array": skill_signals.required_skills,
            "optional_skills_array": skill_signals.optional_skills,
            "negated_skills_array": skill_signals.negated_skills,
            "all_detected_skills_array": skill_signals.all_detected_skills,
            "collected_at": datetime.now(timezone.utc).isoformat(),
            "raw": record,
        }
        return normalized

    def _mock_records(self) -> list[dict[str, Any]]:
        return [
            {
                "id": "mock-1",
                "title": "Senior Data Engineer",
                "company": "Acme Analytics",
                "location": "New York, NY",
                "posted_date": "2026-03-01",
                "description": "Build ETL with Python SQL Airflow and Snowflake on AWS. Use Docker and Terraform.",
            },
            {
                "id": "mock-2",
                "title": "Data Platform Engineer",
                "company": "Delta Data",
                "location": "Austin, TX",
                "posted_date": "2026-02-25",
                "description": "Develop Spark pipelines and orchestration with Dagster. Deploy on Kubernetes and Azure.",
            },
            {
                "id": "mock-3",
                "title": "Analytics Engineer",
                "company": "Northwind",
                "location": "Remote, US",
                "posted_date": "2026-02-22",
                "description": "Model warehouse data in Snowflake and BigQuery using SQL and Python.",
            },
        ]

    def collect(self) -> list[dict[str, Any]]:
        api_url = self.cfg.api_url.strip()
        if not api_url or "example.com" in api_url:
            if self.cfg.use_mock_if_empty:
                return [self._normalize(r) for r in self._mock_records()]
            raise CollectorError("JOB_API_URL is empty/placeholder and mock fallback is disabled")

        all_rows: list[dict[str, Any]] = []
        for page in range(1, self.cfg.max_pages + 1):
            page_rows = self._fetch_page(page)
            if not page_rows:
                break
            all_rows.extend(page_rows)
            if len(page_rows) < self.cfg.page_size:
                break

        if not all_rows and self.cfg.use_mock_if_empty:
            all_rows = self._mock_records()

        return [self._normalize(r) for r in all_rows]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Collect job postings and write JSONL micro-batches.")
    parser.add_argument("--max-pages", type=int, default=5)
    parser.add_argument("--run-date", type=str, default=os.getenv("RUN_DATE", ""))
    parser.add_argument("--disable-mock", action="store_true", help="Disable mock fallback when API is unavailable.")
    return parser.parse_args()


def build_config(args: argparse.Namespace) -> CollectorConfig:
    run_date_str = args.run_date.strip()
    run_date = date.fromisoformat(run_date_str) if run_date_str else date.today()

    return CollectorConfig(
        api_url=os.getenv("JOB_API_URL", "https://example.com/jobs"),
        api_key=os.getenv("JOB_API_KEY", ""),
        query=os.getenv("JOB_QUERY", "Data Engineer"),
        location=os.getenv("JOB_LOCATION", "United States"),
        page_size=int(os.getenv("JOB_PAGE_SIZE", "100")),
        source_name=os.getenv("SOURCE_NAME", "job_api"),
        output_dir=os.getenv("RAW_OUTPUT_DIR", "data/raw"),
        batch_size=int(os.getenv("BATCH_SIZE", "500")),
        run_date=run_date,
        max_pages=args.max_pages,
        use_mock_if_empty=not args.disable_mock,
    )


def main() -> None:
    load_dotenv()
    args = parse_args()
    cfg = build_config(args)

    repo_root = Path(__file__).resolve().parents[2]
    skills_path = repo_root / "config" / "skills.yml"

    extractor = SkillExtractor(skills_path=skills_path)
    collector = JobCollector(cfg=cfg, skill_extractor=extractor)

    rows = collector.collect()

    writer = JsonlBatchWriter(output_root=cfg.output_dir, run_date=cfg.run_date, batch_size=cfg.batch_size)
    result = writer.write(rows)

    print(
        f"Collected {result.rows_written} rows. "
        f"Wrote {result.files_written} file(s) to {result.output_root.as_posix()}."
    )


if __name__ == "__main__":
    main()
