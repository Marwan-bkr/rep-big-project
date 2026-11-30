#!/usr/bin/env python3
"""Generate a deterministic synthetic bike-share trip dataset."""

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path


STATIONS = (
    "Central Library",
    "River Park",
    "University",
    "Old Town",
    "North Market",
    "Museum",
    "West Station",
    "Botanical Garden",
)
START = datetime(2026, 9, 1)
FIELDS = (
    "trip_id",
    "started_at",
    "origin_station",
    "destination_station",
    "duration_seconds",
    "rider_type",
)


def generate(output: Path, rows: int = 20_000, seed: int = 20260901) -> None:
    rng = random.Random(seed)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=FIELDS)
        writer.writeheader()
        for index in range(rows):
            started_at = START + timedelta(
                minutes=rng.randrange(30 * 24 * 60),
                seconds=rng.randrange(60),
            )
            duration = rng.randint(120, 3600)
            destination = rng.choice(STATIONS)

            # Deliberate quality defects, with documented, repeatable counts.
            if index % 97 == 0:
                duration = 0
            elif index % 131 == 0:
                duration = 9_000
            if index % 211 == 0:
                destination = ""

            writer.writerow(
                {
                    "trip_id": f"TRIP-{index + 1:06d}",
                    "started_at": started_at.isoformat(timespec="seconds"),
                    "origin_station": rng.choice(STATIONS),
                    "destination_station": destination,
                    "duration_seconds": duration,
                    "rider_type": rng.choice(("member", "casual")),
                }
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("data/raw/trips.csv"))
    parser.add_argument("--rows", type=int, default=20_000)
    parser.add_argument("--seed", type=int, default=20260901)
    args = parser.parse_args()
    if args.rows < 1:
        parser.error("--rows must be positive")
    generate(args.output, args.rows, args.seed)
    print(f"Wrote {args.rows} rows to {args.output} ({args.output.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
