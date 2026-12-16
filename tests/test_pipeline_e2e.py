"""End-to-end idempotency test: runs all 8 ETL stages TWICE on the same day and asserts zero duplicates."""

from __future__ import annotations

import tempfile
import unittest
from datetime import date
from pathlib import Path

from editorial_pipeline.config import PipelineConfig
from editorial_pipeline.db import WarehouseDB
from editorial_pipeline.demo.generator import SyntheticNewsroomSource
from editorial_pipeline.orchestrator import run_daily_pipeline

ALL_TABLES = (
    "raw_ga4_daily",
    "home_ga4_cities",
    "processed_cms_daily",
    "processed_ga4_cms_daily",
    "home_ga4_regions",
    "ga4_events_daily",
    "ga4_site_monthly",
    "ga4_videos_daily",
)


class TestEndToEndIdempotency(unittest.TestCase):
    def test_running_full_pipeline_twice_produces_zero_duplicates(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "idempotency_test.db"
            config = PipelineConfig.for_demo(sqlite_path=db_path)
            db = WarehouseDB(config.db)
            target_day = date(2026, 12, 10)
            source = SyntheticNewsroomSource(reference_end_date=target_day, history_days=10, seed=7)

            # Run #1
            steps_run1 = run_daily_pipeline(
                config, db, source, source, target_date=target_day, parallel=False
            )
            self.assertEqual(len(steps_run1), 8)
            self.assertTrue(all(s["status"] == "success" for s in steps_run1))

            counts_after_run1 = {
                tbl: db.query_dicts(f"SELECT COUNT(*) AS n FROM {tbl}")[0]["n"]
                for tbl in ALL_TABLES
            }
            for tbl, count in counts_after_run1.items():
                self.assertGreater(count, 0, f"Expected non-zero rows in {tbl}")

            # Run #2 on the EXACT same date (simulates 2x/day production re-run)
            steps_run2 = run_daily_pipeline(
                config, db, source, source, target_date=target_day, parallel=False
            )
            self.assertTrue(all(s["status"] == "success" for s in steps_run2))

            counts_after_run2 = {
                tbl: db.query_dicts(f"SELECT COUNT(*) AS n FROM {tbl}")[0]["n"]
                for tbl in ALL_TABLES
            }
            self.assertEqual(
                counts_after_run1,
                counts_after_run2,
                "Re-running the 8-stage pipeline for the same date must be 100% idempotent.",
            )


if __name__ == "__main__":
    unittest.main()
