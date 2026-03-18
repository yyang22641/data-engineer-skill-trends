from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.load.jsonl_writer import JsonlBatchWriter


def read_templates(path: Path) -> list[dict]:
    rows = []
    for fp in sorted(path.rglob("*.jsonl")):
        with fp.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
    return rows


def perturb(record: dict, seed: int) -> dict:
    rnd = random.Random(seed)
    row = dict(record)

    # Randomly shift collected time to simulate out-of-order events.
    shift_minutes = rnd.randint(-720, 720)
    row["collected_at"] = (datetime.now(timezone.utc) + timedelta(minutes=shift_minutes)).isoformat()

    # Slight content drift to simulate posting updates.
    if rnd.random() < 0.2:
        row["description"] = f"{row.get('description', '')} Experience with CI/CD pipelines preferred."

    return row


def generate_events(templates: list[dict], multiplier: int, dup_rate: float) -> list[dict]:
    if not templates:
        return []

    events = []
    seq = 0
    for _ in range(multiplier):
        for t in templates:
            seq += 1
            events.append(perturb(t, seed=seq))
            if random.random() < dup_rate:
                events.append(dict(events[-1]))

    random.shuffle(events)
    return events


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate burst traffic with duplicates and out-of-order events.")
    parser.add_argument("--input-dir", required=True, help="Template JSONL directory")
    parser.add_argument("--output-dir", required=True, help="Output JSONL directory")
    parser.add_argument("--multiplier", type=int, default=5)
    parser.add_argument("--dup-rate", type=float, default=0.15)
    parser.add_argument("--batch-size", type=int, default=500)
    args = parser.parse_args()

    templates = read_templates(Path(args.input_dir))
    events = generate_events(templates=templates, multiplier=args.multiplier, dup_rate=args.dup_rate)

    writer = JsonlBatchWriter(
        output_root=args.output_dir,
        run_date=datetime.now(timezone.utc).date(),
        batch_size=args.batch_size,
    )
    result = writer.write(events)

    print(
        f"Generated {result.rows_written} simulated events "
        f"into {result.files_written} file(s) under {result.output_root.as_posix()}"
    )


if __name__ == "__main__":
    main()
