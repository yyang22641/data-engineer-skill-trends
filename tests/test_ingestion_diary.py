from __future__ import annotations

from datetime import date
from pathlib import Path

from src.load.ingestion_diary import append_ingestion_diary_entry


def test_append_ingestion_diary_entry(tmp_path: Path) -> None:
    output = tmp_path / 'ingestion_diary.md'

    append_ingestion_diary_entry(
        run_date=date(2026, 3, 18),
        source='adzuna_us',
        files_loaded=1,
        rows_loaded=50,
        stage_prefix='jobs/us/2026/03/18',
        output_path=output,
    )

    text = output.read_text(encoding='utf-8')
    assert 'Jonny felt' in text
    assert 'executed_at=' in text
    assert '50 rows' in text
    assert '`adzuna_us`' in text
    assert 'Partition date: `2026-03-18`' in text
    assert '`jobs/us/2026/03/18`' in text
