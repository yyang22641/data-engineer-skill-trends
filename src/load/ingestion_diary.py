from __future__ import annotations

import hashlib
from datetime import date, datetime
from pathlib import Path

ADJECTIVES = [
    "Radiant",
    "Sunny",
    "Brave",
    "Cheerful",
    "Dashing",
    "Golden",
    "Lively",
    "Bright",
    "Stellar",
    "Warm",
]

MOODS = [
    "sleepy",
    "curious",
    "calm",
    "grumpy",
    "restless",
    "dreamy",
    "focused",
    "playful",
    "proud",
    "bored",
]


def _pick_style(run_date: date, rows_loaded: int) -> tuple[str, str]:
    seed = hashlib.sha256(f"{run_date.isoformat()}|{rows_loaded}".encode("utf-8")).hexdigest()
    adjective = ADJECTIVES[int(seed[:8], 16) % len(ADJECTIVES)]
    mood = MOODS[int(seed[8:16], 16) % len(MOODS)]
    return adjective, mood


def append_ingestion_diary_entry(
    run_date: date,
    source: str,
    files_loaded: int,
    rows_loaded: int,
    stage_prefix: str,
    output_path: str | Path = "logs/ingestion_diary.md",
) -> Path:
    adjective, mood = _pick_style(run_date, rows_loaded)
    diary_name = f"{adjective} Jonny"
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    executed_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    file_word = "file" if files_loaded == 1 else "files"
    row_word = "row" if rows_loaded == 1 else "rows"
    entry = (
        f"- executed_at={executed_at}: {diary_name} felt {mood} and loaded {rows_loaded} {row_word} "
        f"from `{source}` into Snowflake RAW across {files_loaded} {file_word}. "
        f"Partition date: `{run_date.isoformat()}`. Stage slice: `{stage_prefix}`.\n"
    )
    with path.open("a", encoding="utf-8") as handle:
        handle.write(entry)
    return path
