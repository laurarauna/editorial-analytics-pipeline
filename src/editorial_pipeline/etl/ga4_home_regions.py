"""Stage 5: Regional portal pages audience -> ``home_ga4_regions``.

Optimization over legacy script: fetches ALL configured regional paths in a single
server-side ``IN_LIST`` GA4 API call with ``unifiedPagePathScreen`` as a dimension,
instead of issuing N separate client sessions and API loops.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Any

from editorial_pipeline.config import PipelineConfig
from editorial_pipeline.db import WarehouseDB
from editorial_pipeline.ga4_client import GA4DataSource

logger = logging.getLogger(__name__)

TABLE_NAME = "home_ga4_regions"
COLUMNS = (
    "city",
    "region",
    "start_date_ga4",
    "end_date_ga4",
    "property_id",
    "unified_page_path",
    "screen_page_views",
    "sessions",
    "total_users",
)


def run_ga4_home_regions_etl(
    config: PipelineConfig,
    db: WarehouseDB,
    ga4: GA4DataSource,
    target_date: date | None = None,
) -> dict[str, Any]:
    day = target_date or config.yesterday()
    next_day = day + timedelta(days=1)
    prop_id = config.ga4.primary_property_id

    raw_rows = ga4.fetch_home_regions(prop_id, day, day, config.ga4.regional_paths)
    if not raw_rows:
        logger.warning("[%s] No regional page traffic found for %s.", TABLE_NAME, day)
        return {"table": TABLE_NAME, "date": str(day), "rows_loaded": 0}

    aggregated: dict[tuple[str, str, str], dict[str, Any]] = {}
    for row in raw_rows:
        city = str(row.get("city") or "(not set)").strip().lower()[:150]
        region = str(row.get("region") or "").strip().lower()[:150]
        page_path = str(row.get("unified_page_path") or "").strip().lower()[:255]
        key = (city, region, page_path)
        if key not in aggregated:
            aggregated[key] = {
                "city": city,
                "region": region,
                "start_date_ga4": day,
                "end_date_ga4": day,
                "property_id": prop_id,
                "unified_page_path": page_path,
                "screen_page_views": int(row.get("screen_page_views", 0)),
                "sessions": int(row.get("sessions", 0)),
                "total_users": int(row.get("total_users", 0)),
            }
        else:
            acc = aggregated[key]
            acc["screen_page_views"] += int(row.get("screen_page_views", 0))
            acc["sessions"] += int(row.get("sessions", 0))
            acc["total_users"] += int(row.get("total_users", 0))

    records = list(aggregated.values())
    loaded = db.replace_partition(
        TABLE_NAME,
        COLUMNS,
        records,
        (
            f"DELETE FROM {TABLE_NAME} "
            "WHERE start_date_ga4 >= ? AND start_date_ga4 < ? AND property_id = ?"
        ),
        [str(day), str(next_day), prop_id],
    )
    return {"table": TABLE_NAME, "date": str(day), "rows_loaded": loaded}
