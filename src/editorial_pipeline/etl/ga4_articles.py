"""Stage 1: Daily GA4 article-level audience ETL -> ``raw_ga4_daily``.

Extracts daily metrics by ``pagePath`` for the flagship property, extracts the numeric
CMS article ID suffix (``-<digits>.<digits>``), aggregates duplicate URL variants per ID,
and atomically replaces the target date partition.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Any

from editorial_pipeline.config import PipelineConfig
from editorial_pipeline.db import WarehouseDB
from editorial_pipeline.ga4_client import GA4DataSource, clean_ga4_title, extract_id_from_url

logger = logging.getLogger(__name__)

TABLE_NAME = "raw_ga4_daily"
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
)


def run_ga4_articles_etl(
    config: PipelineConfig,
    db: WarehouseDB,
    ga4: GA4DataSource,
    target_date: date | None = None,
) -> dict[str, Any]:
    day = target_date or config.yesterday()
    next_day = day + timedelta(days=1)

    raw_rows = ga4.fetch_article_audience(config.ga4.primary_property_id, day, day)
    if not raw_rows:
        logger.warning("[%s] No GA4 article rows returned for %s.", TABLE_NAME, day)
        return {"table": TABLE_NAME, "date": str(day), "rows_loaded": 0}

    aggregated: dict[str, dict[str, Any]] = {}
    for row in raw_rows:
        article_id = extract_id_from_url(row.get("page_path"), require_decimal=True)
        if not article_id:
            continue

        page_path = clean_ga4_title(row.get("page_path", ""))[:255]
        if article_id not in aggregated:
            aggregated[article_id] = {
                "id": article_id,
                "page_path": page_path,
                "screen_page_views": int(row.get("screen_page_views", 0)),
                "user_engagement_duration": int(row.get("user_engagement_duration", 0)),
                "total_users": int(row.get("total_users", 0)),
                "scrolled_users": int(row.get("scrolled_users", 0)),
                "active_users": int(row.get("active_users", 0)),
                "sessions": int(row.get("sessions", 0)),
                "engaged_sessions": int(row.get("engaged_sessions", 0)),
                "start_date_ga4": day,
                "end_date_ga4": day,
            }
        else:
            acc = aggregated[article_id]
            acc["screen_page_views"] += int(row.get("screen_page_views", 0))
            acc["user_engagement_duration"] += int(row.get("user_engagement_duration", 0))
            acc["total_users"] += int(row.get("total_users", 0))
            acc["scrolled_users"] += int(row.get("scrolled_users", 0))
            acc["active_users"] += int(row.get("active_users", 0))
            acc["sessions"] += int(row.get("sessions", 0))
            acc["engaged_sessions"] += int(row.get("engaged_sessions", 0))

    records = list(aggregated.values())
    if not records:
        logger.warning("[%s] No valid article IDs extracted for %s.", TABLE_NAME, day)
        return {"table": TABLE_NAME, "date": str(day), "rows_loaded": 0}

    loaded = db.replace_partition(
        TABLE_NAME,
        COLUMNS,
        records,
        f"DELETE FROM {TABLE_NAME} WHERE start_date_ga4 >= ? AND start_date_ga4 < ?",
        [str(day), str(next_day)],
    )
    return {"table": TABLE_NAME, "date": str(day), "rows_loaded": loaded}
