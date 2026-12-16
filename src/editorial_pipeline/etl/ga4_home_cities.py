"""Stage 2: Daily Homepage audience by city & state -> ``home_ga4_cities``.

Collects homepage (``unifiedPagePathScreen == '/'``) traffic broken down by ``city`` and
``region`` across all configured outlet properties and atomically replaces ``(day, property_id)``.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Any

from editorial_pipeline.config import PipelineConfig
from editorial_pipeline.db import WarehouseDB
from editorial_pipeline.ga4_client import GA4DataSource

logger = logging.getLogger(__name__)

TABLE_NAME = "home_ga4_cities"
COLUMNS = (
    "city",
    "region",
    "start_date_ga4",
    "end_date_ga4",
    "property_id",
    "screen_page_views",
    "sessions",
    "total_users",
)


def run_ga4_home_cities_etl(
    config: PipelineConfig,
    db: WarehouseDB,
    ga4: GA4DataSource,
    target_date: date | None = None,
) -> dict[str, Any]:
    day = target_date or config.yesterday()
    next_day = day + timedelta(days=1)

    aggregated: dict[tuple[str, str, str], dict[str, Any]] = {}
    loaded_props: set[str] = set()

    for prop_id in config.ga4.all_property_ids:
        raw_rows = ga4.fetch_home_cities(prop_id, day, day)
        if not raw_rows:
            continue
        loaded_props.add(prop_id)
        for row in raw_rows:
            city = (str(row.get("city") or "(not set)").strip())[:150]
            region = (str(row.get("region") or "").strip())[:150]
            key = (prop_id, city, region)
            if key not in aggregated:
                aggregated[key] = {
                    "city": city,
                    "region": region,
                    "start_date_ga4": day,
                    "end_date_ga4": day,
                    "property_id": prop_id,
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
    if not records:
        logger.warning("[%s] No homepage city data extracted for %s.", TABLE_NAME, day)
        return {"table": TABLE_NAME, "date": str(day), "rows_loaded": 0}

    prop_list = sorted(loaded_props)
    placeholders = ", ".join("?" for _ in prop_list)
    loaded = db.replace_partition(
        TABLE_NAME,
        COLUMNS,
        records,
        (
            f"DELETE FROM {TABLE_NAME} "
            f"WHERE start_date_ga4 >= ? AND start_date_ga4 < ? "
            f"AND property_id IN ({placeholders})"
        ),
        [str(day), str(next_day), *prop_list],
    )
    return {"table": TABLE_NAME, "date": str(day), "rows_loaded": loaded}
