"""Stage 4: GA4 × CMS Enriched Join -> ``processed_ga4_cms_daily``.

Depends on Stage 1 (``raw_ga4_daily``) and Stage 3 (``processed_cms_daily``).
Uses a session-scoped temporary table (``#ids_ga4`` / ``temp_ids_ga4``) to fetch ONLY
the CMS articles that received GA4 traffic on the target date — eliminating full-table
scans of historical editorial catalogs while preserving long-tail/evergreen tracking.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Any

from editorial_pipeline.config import PipelineConfig
from editorial_pipeline.db import WarehouseDB
from editorial_pipeline.ga4_client import extract_id_from_url

logger = logging.getLogger(__name__)

RAW_GA4_TABLE = "raw_ga4_daily"
CMS_TABLE = "processed_cms_daily"
TARGET_TABLE = "processed_ga4_cms_daily"

COLUMNS = (
    "id",
    "page_path",
    "screen_page_views",
    "user_engagement_duration",
    "total_users",
    "scrolled_users",
    "active_users",
    "sessions",
    "engaged_sessions",
    "start_date_ga4",
    "end_date_ga4",
    "section_raw",
    "title",
    "published_at",
    "author",
    "url_path",
    "section_standardized",
    "is_staff_match",
    "similarity_score",
    "matched_hr_name",
    "is_internal_content",
    "author_count",
    "predicted_sentiment",
)


def run_join_ga4_cms_etl(
    config: PipelineConfig,
    db: WarehouseDB,
    target_date: date | None = None,
) -> dict[str, Any]:
    day = target_date or config.yesterday()
    next_day = day + timedelta(days=1)

    ga4_rows = db.query_dicts(
        f"SELECT * FROM {RAW_GA4_TABLE} WHERE start_date_ga4 >= ? AND start_date_ga4 < ?",
        params=[str(day), str(next_day)],
    )
    if not ga4_rows:
        logger.warning("[%s] No GA4 rows found for %s.", TARGET_TABLE, day)
        return {"table": TARGET_TABLE, "date": str(day), "rows_loaded": 0}

    ga4_by_id: dict[str, dict[str, Any]] = {}
    for row in ga4_rows:
        article_id = str(row.get("id") or "").strip()
        if not article_id:
            article_id = extract_id_from_url(row.get("page_path"), require_decimal=True) or ""
        if article_id:
            ga4_by_id[article_id] = row

    unique_ids = sorted(ga4_by_id.keys())
    if not unique_ids:
        return {"table": TARGET_TABLE, "date": str(day), "rows_loaded": 0}

    # Filtered read via temp table (#ids_ga4) instead of SELECT * FROM processed_cms_daily
    cms_rows = db.fetch_cms_for_ids(CMS_TABLE, unique_ids)
    if not cms_rows:
        logger.warning("[%s] No matching CMS metadata for %d GA4 IDs on %s.", TARGET_TABLE, len(unique_ids), day)
        return {"table": TARGET_TABLE, "date": str(day), "rows_loaded": 0}

    merged: list[dict[str, Any]] = []
    seen_pk: set[tuple[str, str, str]] = set()
    duplicates_dropped = 0

    for cms in cms_rows:
        article_id = str(cms["id"]).strip()
        ga4_row = ga4_by_id.get(article_id)
        if ga4_row is None:
            continue

        author = str(cms.get("author") or "").strip()
        start_date_str = str(ga4_row["start_date_ga4"])[:10]
        if not author or not start_date_str:
            continue

        # Case-insensitive PK deduplication matching SQL Server collation
        pk = (article_id.lower(), start_date_str, author.lower())
        if pk in seen_pk:
            duplicates_dropped += 1
            continue
        seen_pk.add(pk)

        merged.append(
            {
                "id": article_id,
                "page_path": ga4_row["page_path"],
                "screen_page_views": int(ga4_row["screen_page_views"]),
                "user_engagement_duration": int(ga4_row["user_engagement_duration"]),
                "total_users": int(ga4_row["total_users"]),
                "scrolled_users": int(ga4_row["scrolled_users"]),
                "active_users": int(ga4_row["active_users"]),
                "sessions": int(ga4_row["sessions"]),
                "engaged_sessions": int(ga4_row["engaged_sessions"]),
                "start_date_ga4": start_date_str,
                "end_date_ga4": str(ga4_row["end_date_ga4"])[:10],
                "section_raw": cms["section_raw"],
                "title": cms["title"],
                "published_at": cms["published_at"],
                "author": author,
                "url_path": cms["url_path"],
                "section_standardized": cms["section_standardized"],
                "is_staff_match": int(cms["is_staff_match"]),
                "similarity_score": float(cms["similarity_score"]),
                "matched_hr_name": cms["matched_hr_name"],
                "is_internal_content": int(cms["is_internal_content"]),
                "author_count": int(cms["author_count"]),
                "predicted_sentiment": cms["predicted_sentiment"],
            }
        )

    if duplicates_dropped:
        logger.warning("[%s] Dropped %d case-insensitive PK duplicate(s).", TARGET_TABLE, duplicates_dropped)

    if not merged:
        return {"table": TARGET_TABLE, "date": str(day), "rows_loaded": 0}

    loaded = db.replace_partition(
        TARGET_TABLE,
        COLUMNS,
        merged,
        f"DELETE FROM {TARGET_TABLE} WHERE start_date_ga4 >= ? AND start_date_ga4 < ?",
        [str(day), str(next_day)],
    )
    return {"table": TARGET_TABLE, "date": str(day), "rows_loaded": loaded}
