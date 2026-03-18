from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Iterable


@dataclass
class BatchWriteResult:
    files_written: int
    rows_written: int
    output_root: Path


class JsonlBatchWriter:
    """Write records as JSONL micro-batches partitioned by date."""

    def __init__(self, output_root: str | Path, run_date: date, batch_size: int = 500) -> None:
        self.output_root = Path(output_root)
        self.run_date = run_date
        self.batch_size = batch_size

    def _partition_dir(self) -> Path:
        d = self.run_date
        return self.output_root / "jobs" / "us" / f"{d.year:04d}" / f"{d.month:02d}" / f"{d.day:02d}"

    def write(self, records: Iterable[dict]) -> BatchWriteResult:
        rows = list(records)
        part_dir = self._partition_dir()
        part_dir.mkdir(parents=True, exist_ok=True)

        file_count = 0
        for i in range(0, len(rows), self.batch_size):
            chunk = rows[i : i + self.batch_size]
            file_count += 1
            file_path = part_dir / f"part-{file_count:04d}.jsonl"
            with file_path.open("w", encoding="utf-8") as f:
                for row in chunk:
                    f.write(json.dumps(row, ensure_ascii=False))
                    f.write("\n")

        return BatchWriteResult(files_written=file_count, rows_written=len(rows), output_root=self.output_root)
