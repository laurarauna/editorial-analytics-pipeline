"""Stage 7: Monthly site-wide deduplicated KPIs -> ``ga4_site_monthly``.

Queries GA4 directly across the Month-to-Date (day 1..D-1) range so non-additive metrics
(unique users, active users, new users, average session duration, pageviews/user) remain
accurately deduplicated. On days 1-3 of each month, automatically reprocesses the closed
previous month to absorb GA4 attribution latency, persisting via idempotent UPSERT/MERGE.
"""

from __future__ import annotations

import calendar
import logging
from datetime import date, datetime, timedelta
from typing import Any

from editorial_pipeline.config import PipelineConfig
from editorial_pipeline.db import WarehouseDB
from editorial_pipeline.ga4_client import GA4DataSource

logger = logging.getLogger(__name__)

TABLE_NAME = "ga4_site_monthly"


def month_bounds(year: int, month: int) -> tuple[date, date]:
    last_day = calendar.monthrange(year, month)[1]
    return date(year, month, 1), date(year, month, last_day)


def parse_year_month(value: str) -> tuple[int, int]:
    dt = datetime.strptime(value, "%Y-%m")
    return dt.year, dt.month


def build_target_windows(
    reference_yesterday: date,
    *,
    start_month: str | None = None,
    end_month: str | None = None,
    close_month_lookback_days: int = 3,
) -> list[tuple[date, date, bool]]:
    """Build list of ``(start_date, end_date, is_closed)`` monthly windows."""
    if start_month:
        start_y, start_m = parse_year_month(start_month)
        if end_month:
            end_y, end_m = parse_year_month(end_month)
        else:
            end_y, end_m = reference_yesterday.year, reference_yesterday.month

        windows: list[tuple[date, date, bool]] = []
        y, m = start_y, start_m
        while (y, m) <= (end_y, end_m):
            m_start, m_end = month_bounds(y, m)
            if m_start > reference_yesterday:
                break
            effective_end = min(m_end, reference_yesterday)
            windows.append((m_start, effective_end, effective_end == m_end))
            y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        return windows

    windows = []
    if reference_yesterday.day <= close_month_lookback_days:
        prev_last_day = reference_yesterday.replace(day=1) - timedelta(days=1)
        prev_start, prev_end = month_bounds(prev_last_day.year, prev_last_day.month)
        windows.append((prev_start, prev_end, True))

    curr_start, curr_end = month_bounds(reference_yesterday.year, reference_yesterday.month)
    windows.append((curr_start, reference_yesterday, reference_yesterday == curr_end))
    return windows


def run_ga4_site_monthly_etl(
    config: PipelineConfig,
    db: WarehouseDB,
    ga4: GA4DataSource,
    target_date: date | None = None,
    *,
    start_month: str | None = None,
    end_month: str | None = None,
) -> dict[str, Any]:
    ref_day = target_date or config.yesterday()
    windows = build_target_windows(
        ref_day,
        start_month=start_month,
        end_month=end_month,
        close_month_lookback_days=config.ga4.close_month_lookback_days,
    )
    if not windows:
        return {"table": TABLE_NAME, "rows_loaded": 0, "months": []}

    prop_id = config.ga4.primary_property_id
    now_local = config.now().replace(tzinfo=None, microsecond=0)
    records: list[dict[str, Any]] = []

    for start_dt, end_dt, is_closed in windows:
        kpis = ga4.fetch_monthly_site_kpis(
            prop_id, start_dt, end_dt, config.ga4.web_stories_fragment
        )
        active_users = int(kpis.get("active_users", 0))
        engagement_sec = int(kpis.get("total_engagement_sec", 0))
        avg_eng = round(engagement_sec / active_users, 2) if active_users > 0 else 0.0

        records.append(
            {
                "property_id": prop_id,
                "year_month": start_dt.strftime("%Y-%m"),
                "month_ref_date": start_dt,
                "collection_start_date": start_dt,
                "collection_end_date": end_dt,
                "is_month_closed": 1 if is_closed else 0,
                "page_view": int(kpis.get("page_view", 0)),
                "screen_view": int(kpis.get("screen_view", 0)),
                "video_play": int(kpis.get("video_play", 0)),
                "page_view_web_stories": int(kpis.get("page_view_web_stories", 0)),
                "total_views": int(kpis.get("total_views", 0)),
                "sessions": int(kpis.get("sessions", 0)),
                "total_users": int(kpis.get("total_users", 0)),
                "active_users": active_users,
                "new_users": int(kpis.get("new_users", 0)),
                "total_engagement_sec": engagement_sec,
                "avg_engagement_active_user_sec": avg_eng,
                "avg_session_duration_sec": round(float(kpis.get("avg_session_duration_sec", 0.0)), 2),
                "pageviews_per_user": round(float(kpis.get("pageviews_per_user", 0.0)), 4),
                "updated_at": now_local,
            }
        )

    loaded = db.upsert_monthly_kpis(TABLE_NAME, records)
    return {
        "table": TABLE_NAME,
        "rows_loaded": loaded,
        "months": [r["year_month"] for r in records],
    }
