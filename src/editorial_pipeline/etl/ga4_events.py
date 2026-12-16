"""Stage 6: Daily article interaction & conversion events -> ``ga4_events_daily``.

Optimization over legacy script: pushes the ``eventName IN_LIST`` filter server-side
to the GA4 Data API instead of downloading all site events and discarding noise in Python,
then pivots into normalized event columns and consolidates totals per article ID.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Any

from editorial_pipeline.config import EVENT_NAME_TO_COLUMN, PipelineConfig
from editorial_pipeline.db import WarehouseDB
from editorial_pipeline.ga4_client import GA4DataSource, clean_ga4_title, extract_id_from_url

logger = logging.getLogger(__name__)

TABLE_NAME = "ga4_events_daily"
EVENT_COLUMNS = tuple(EVENT_NAME_TO_COLUMN.values())
COLUMNS = ("id", "page_title", "start_date_ga4", "end_date_ga4", *EVENT_COLUMNS)


def run_ga4_events_etl(
    config: PipelineConfig,
    db: WarehouseDB,
    ga4: GA4DataSource,
    target_date: date | None = None,
) -> dict[str, Any]:
    day = target_date or config.yesterday()
    next_day = day + timedelta(days=1)
    event_names = list(EVENT_NAME_TO_COLUMN.keys())

    pivoted: dict[str, dict[str, Any]] = {}

    for prop_id in config.ga4.all_property_ids:
        raw_rows = ga4.fetch_article_events(prop_id, day, day, event_names)
        for row in raw_rows:
            event_name = row.get("event_name", "")
            db_col = EVENT_NAME_TO_COLUMN.get(event_name)
            if not db_col:
                continue

            article_id = extract_id_from_url(row.get("page_path"), require_decimal=False)
            if not article_id:
                continue

            if article_id not in pivoted:
                rec: dict[str, Any] = {
                    "id": article_id,
                    "page_title": clean_ga4_title(row.get("page_title", ""))[:255],
                    "start_date_ga4": day,
                    "end_date_ga4": day,
                }
                for col in EVENT_COLUMNS:
                    rec[col] = 0
                pivoted[article_id] = rec

            pivoted[article_id][db_col] += int(row.get("event_count", 0))

    records = list(pivoted.values())
    if not records:
        logger.warning("[%s] No article interaction events extracted for %s.", TABLE_NAME, day)
        return {"table": TABLE_NAME, "date": str(day), "rows_loaded": 0}

    loaded = db.replace_partition(
        TABLE_NAME,
        COLUMNS,
        records,
        f"DELETE FROM {TABLE_NAME} WHERE start_date_ga4 >= ? AND start_date_ga4 < ?",
        [str(day), str(next_day)],
    )
    return {"table": TABLE_NAME, "date": str(day), "rows_loaded": loaded}
