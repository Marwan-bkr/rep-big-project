#!/usr/bin/env python3
"""Independently verify Spark aggregates using only Python's standard library."""

import argparse
import csv
import glob
import math
from collections import defaultdict
from datetime import datetime
from pathlib import Path


def expected_aggregates(raw_path: Path) -> dict[tuple[str, int], tuple[int, float]]:
    grouped: dict[tuple[str, int], list[int]] = defaultdict(list)
    with raw_path.open(newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            try:
                started_at = datetime.fromisoformat(row["started_at"])
                duration = int(row["duration_seconds"])
            except (TypeError, ValueError):
                continue
            origin = row["origin_station"].strip()
            destination = row["destination_station"].strip()
            if not origin or not destination or not 1 <= duration <= 7200:
                continue
            grouped[(origin, started_at.hour)].append(duration)
    return {
        key: (len(durations), round(sum(durations) / len(durations), 2))
        for key, durations in grouped.items()
    }


def verify(raw_path: Path, output_dir: Path) -> int:
    expected = expected_aggregates(raw_path)
    actual: dict[tuple[str, int], tuple[int, float]] = {}
    output_files = sorted(glob.glob(str(output_dir / "part-*.csv")))
    if not output_files:
        raise ValueError(f"No Spark part-*.csv files found in {output_dir}")
    for output_file in output_files:
        with open(output_file, newline="", encoding="utf-8") as file:
            for row in csv.DictReader(file):
                key = (row["origin_station"], int(row["hour"]))
                actual[key] = (int(row["trip_count"]), float(row["avg_duration_seconds"]))
    if expected.keys() != actual.keys():
        raise ValueError(
            f"Aggregate keys differ: expected {len(expected)}, found {len(actual)}"
        )
    for key, (count, average) in expected.items():
        actual_count, actual_average = actual[key]
        if count != actual_count or not math.isclose(average, actual_average, abs_tol=0.01):
            raise ValueError(
                f"Mismatch at {key}: expected {(count, average)}, "
                f"found {(actual_count, actual_average)}"
            )
    print(f"Verified {len(expected)} station-hour aggregates from {raw_path}")
    return len(expected)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    verify(args.raw, args.output_dir)


if __name__ == "__main__":
    main()
