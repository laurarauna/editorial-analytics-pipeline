"""Unit tests for URL ID extraction, video /embed/ canonicalization, and title recovery."""

from __future__ import annotations

import unittest
from datetime import datetime

from editorial_pipeline.etl.ga4_videos_daily import (
    aggregate_video_rows,
    clean_video_title,
    is_generic_title,
    parse_video_metadata,
    title_from_path,
)
from editorial_pipeline.ga4_client import extract_id_from_url


class TestVideosAndUrls(unittest.TestCase):
    def test_extract_id_from_url(self) -> None:
        self.assertEqual(
            extract_id_from_url("/economia/agronegocio-recorde-1.800412", require_decimal=True),
            "1.800412",
        )
        self.assertIsNone(extract_id_from_url("/economia/index", require_decimal=True))
        self.assertEqual(extract_id_from_url("/videos/entrevista-90101", require_decimal=False), "90101")

    def test_embed_canonicalization(self) -> None:
        host, origin, vid, slug, url, is_embed = parse_video_metadata(
            "videos.diariohorizonte.com.br",
            "/embed/entrevista-mobilidade-90101/",
        )
        self.assertEqual(host, "videos.diariohorizonte.com.br")
        self.assertEqual(origin, "video_portal")
        self.assertEqual(vid, "90101")
        self.assertEqual(slug, "/entrevista-mobilidade-90101")
        self.assertEqual(url, "https://videos.diariohorizonte.com.br/entrevista-mobilidade-90101")
        self.assertTrue(is_embed)

    def test_generic_title_rejected_and_recovered(self) -> None:
        cleaned = clean_video_title("Vídeos | Diário Horizonte")
        self.assertTrue(is_generic_title(cleaned))
        self.assertEqual(
            title_from_path("/chuva-intensa-centro-90103"),
            "Chuva intensa centro",
        )

        rows = [
            {
                "raw_date": "20261210",
                "host_name": "videos.diariohorizonte.com.br",
                "page_path": "/embed/entrevista-mobilidade-90101",
                "page_title": "Vídeos | Diário Horizonte",
                "plays": 1200,
            },
            {
                "raw_date": "20261210",
                "host_name": "videos.diariohorizonte.com.br",
                "page_path": "/entrevista-mobilidade-90101",
                "page_title": "Entrevista sobre mobilidade urbana | Vídeos | Diário Horizonte",
                "plays": 400,
            },
        ]
        records = aggregate_video_rows(
            rows,
            property_id="100000001",
            video_portal_hostname="videos.diariohorizonte.com.br",
            brand_suffix="Diário Horizonte",
            now_local=datetime(2026, 12, 11, 8, 0, 0),
        )
        self.assertEqual(len(records), 1)
        rec = records[0]
        self.assertEqual(rec["video_play_total"], 1600)
        self.assertEqual(rec["video_play_embed"], 1200)
        self.assertEqual(rec["video_play_direct"], 400)
        self.assertEqual(rec["video_title"], "Entrevista sobre mobilidade urbana")


if __name__ == "__main__":
    unittest.main()
