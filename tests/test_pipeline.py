import csv
import tempfile
import unittest
from pathlib import Path

from src.generate_data import generate
from src.verify_results import expected_aggregates, verify


class PipelineTest(unittest.TestCase):
    def test_default_dataset_size_and_quality_defects(self):
        with tempfile.TemporaryDirectory() as temporary:
            raw = Path(temporary) / "trips.csv"
            generate(raw)
            self.assertGreaterEqual(raw.stat().st_size, 1_000_000)
            self.assertLessEqual(raw.stat().st_size, 5_000_000)
            with raw.open(newline="", encoding="utf-8") as file:
                rows = list(csv.DictReader(file))
            self.assertEqual(len(rows), 20_000)
            self.assertEqual(sum(row["duration_seconds"] == "0" for row in rows), 207)
            self.assertEqual(sum(row["duration_seconds"] == "9000" for row in rows), 151)
            self.assertEqual(sum(row["destination_station"] == "" for row in rows), 95)
            self.assertEqual(
                sum(
                    row["duration_seconds"] == "0"
                    or row["duration_seconds"] == "9000"
                    or row["destination_station"] == ""
                    for row in rows
                ),
                452,
            )

    def test_verifier_accepts_matching_spark_style_output(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw = root / "trips.csv"
            generate(raw, rows=8)
            expected = expected_aggregates(raw)
            output = root / "spark-output"
            output.mkdir()
            with (output / "part-00000.csv").open("w", newline="", encoding="utf-8") as file:
                writer = csv.writer(file)
                writer.writerow(("origin_station", "hour", "trip_count", "avg_duration_seconds"))
                for (station, hour), (count, average) in expected.items():
                    writer.writerow((station, hour, count, average))
            self.assertEqual(verify(raw, output), len(expected))


if __name__ == "__main__":
    unittest.main()
