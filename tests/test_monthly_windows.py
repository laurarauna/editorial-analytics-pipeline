"""Unit tests for monthly MTD windows, 3-day closed-month lookback, and backfill chunking."""

from __future__ import annotations

import unittest
from datetime import date

from editorial_pipeline.etl.ga4_site_monthly import build_target_windows
from editorial_pipeline.etl.ga4_videos_daily import build_date_chunks


class TestDateWindows(unittest.TestCase):
    def test_daily_mtd_mid_month_only_returns_current_month(self) -> None:
        windows = build_target_windows(date(2026, 11, 15))
        self.assertEqual(len(windows), 1)
        self.assertEqual(windows[0], (date(2026, 11, 1), date(2026, 11, 15), False))

    def test_first_three_days_reprocess_previous_closed_month(self) -> None:
        windows = build_target_windows(date(2026, 12, 2))
        self.assertEqual(len(windows), 2)
        self.assertEqual(windows[0], (date(2026, 11, 1), date(2026, 11, 30), True))
        self.assertEqual(windows[1], (date(2026, 12, 1), date(2026, 12, 2), False))

    def test_backfill_month_range_caps_at_reference_yesterday(self) -> None:
        windows = build_target_windows(
            date(2026, 3, 12), start_month="2026-01", end_month="2026-04"
        )
        self.assertEqual(len(windows), 3)
        self.assertTrue(windows[0][2])  # Jan closed
        self.assertTrue(windows[1][2])  # Feb closed
        self.assertFalse(windows[2][2])  # Mar MTD
        self.assertEqual(windows[2][1], date(2026, 3, 12))

    def test_video_date_chunks_split_by_month(self) -> None:
        chunks = build_date_chunks(date(2026, 1, 20), date(2026, 3, 5))
        self.assertEqual(
            chunks,
            [
                (date(2026, 1, 20), date(2026, 1, 31)),
                (date(2026, 2, 1), date(2026, 2, 28)),
                (date(2026, 3, 1), date(2026, 3, 5)),
            ],
        )


if __name__ == "__main__":
    unittest.main()
