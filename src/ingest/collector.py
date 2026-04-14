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
    api_app_id: str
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

    def _is_adzuna(self) -> bool:
        return "api.adzuna.com" in self.cfg.api_url.lower()

    def _page_url(self, page: int) -> str:
        if not self._is_adzuna():
            return self.cfg.api_url

        api_url = self.cfg.api_url.strip()
        if "{page}" in api_url:
            return api_url.format(page=page)

        marker = "/search/"
        if marker in api_url:
            prefix, suffix = api_url.rsplit(marker, 1)
            suffix_parts = suffix.split("/", 1)
            remainder = f"/{suffix_parts[1]}" if len(suffix_parts) > 1 else ""
            return f"{prefix}{marker}{page}{remainder}"

        return api_url.rstrip("/") + f"/{page}"

    @retry(
        reraise=True,
        retry=retry_if_exception_type((requests.RequestException, CollectorError)),
        wait=wait_exponential(multiplier=1, min=1, max=20),
        stop=stop_after_attempt(4),
    )
    def _fetch_page(self, page: int) -> list[dict[str, Any]]:
        headers: dict[str, str] = {}
        params: dict[str, Any]

        if self._is_adzuna():
            if not self.cfg.api_app_id or not self.cfg.api_key:
                raise CollectorError("Adzuna requires both JOB_API_APP_ID and JOB_API_KEY")
            params = {
                "app_id": self.cfg.api_app_id,
                "app_key": self.cfg.api_key,
                "what": self.cfg.query,
                "where": self.cfg.location,
                "results_per_page": self.cfg.page_size,
                "content-type": "application/json",
            }
        else:
            if self.cfg.api_key:
                headers["Authorization"] = f"Bearer {self.cfg.api_key}"
            params = {
                "query": self.cfg.query,
                "location": self.cfg.location,
                "page": page,
                "page_size": self.cfg.page_size,
            }

        resp = requests.get(self._page_url(page), headers=headers, params=params, timeout=30)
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

    @staticmethod
    def _extract_company(record: dict[str, Any]) -> str:
        company = record.get("company")
        if isinstance(company, dict):
            for key in ("display_name", "name"):
                value = company.get(key)
                if value is not None and str(value).strip():
                    return str(value).strip()
        if company is not None and not isinstance(company, dict) and str(company).strip():
            return str(company).strip()
        for key in ("company_name", "employer"):
            value = record.get(key)
            if value is not None and str(value).strip():
                return str(value).strip()
        return ""

    @staticmethod
    def _extract_location(record: dict[str, Any]) -> str:
        location = record.get("location")
        if isinstance(location, dict):
            value = location.get("display_name")
            if value is not None and str(value).strip():
                return str(value).strip()
            area = location.get("area")
            if isinstance(area, list) and area:
                return ", ".join(str(v).strip() for v in area if str(v).strip())
        for key in ("location", "job_location", "city"):
            value = record.get(key)
            if value is not None and not isinstance(value, dict) and str(value).strip():
                return str(value).strip()
        return ""

    @staticmethod
    def _extract_posted_date(record: dict[str, Any]) -> str:
        value = (
            record.get("created")
            or record.get("posted_date")
            or record.get("date_posted")
            or record.get("published_at")
        )
        if value is None:
            return ""
        value_str = str(value).strip()
        if "T" in value_str:
            return value_str.split("T", 1)[0]
        if " " in value_str and len(value_str) >= 10:
            return value_str[:10]
        return value_str

    @staticmethod
    def _extract_description(record: dict[str, Any]) -> str:
        description = record.get("description") or record.get("description_text") or record.get("snippet")
        return str(description).strip() if description is not None else ""

    @staticmethod
    def _extract_job_id(record: dict[str, Any]) -> str:
        value = record.get("job_id") or record.get("id")
        return str(value).strip() if value is not None else ""

    def _normalize_adzuna(self, record: dict[str, Any]) -> dict[str, Any]:
        title = self._coalesce(record, "title", "job_title", "name")
        company = self._extract_company(record)
        location = self._extract_location(record)
        description = self._extract_description(record)
        posted_date = self._extract_posted_date(record)
        job_id = self._extract_job_id(record)
        redirect_url = self._coalesce(record, "redirect_url", "adref")
        category = record.get("category", {})
        category_label = ""
        if isinstance(category, dict):
            category_label = self._coalesce(category, "label", "tag")
        skill_signals = self.skill_extractor.extract_with_signals(description)

        if not job_id:
            stable = "|".join([title.lower(), company.lower(), location.lower(), posted_date, description[:200].lower()])
            job_id = hashlib.sha256(stable.encode("utf-8")).hexdigest()[:24]

        return {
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
            "salary_min": record.get("salary_min"),
            "salary_max": record.get("salary_max"),
            "salary_is_predicted": record.get("salary_is_predicted"),
            "contract_time": record.get("contract_time"),
            "contract_type": record.get("contract_type"),
            "redirect_url": redirect_url,
            "category": category_label,
            "collected_at": datetime.now(timezone.utc).isoformat(),
            "raw": record,
        }

    def _normalize_generic(self, record: dict[str, Any]) -> dict[str, Any]:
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

        return {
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

    def _normalize(self, record: dict[str, Any]) -> dict[str, Any]:
        if self._is_adzuna():
            return self._normalize_adzuna(record)
        return self._normalize_generic(record)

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
            # Adzuna can return fewer rows than requested per page, so stopping on
            # page_size can prematurely end pagination. For Adzuna, only stop on
            # an empty page or max_pages.
            if not self._is_adzuna() and len(page_rows) < self.cfg.page_size:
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
        api_app_id=os.getenv("JOB_API_APP_ID", ""),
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
