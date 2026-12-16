"""Unified GA4 Data API v1beta client + synthetic provider interface.

Key optimizations over legacy scripts:
1. Single reusable BetaAnalyticsDataClient instance per run (instead of re-instantiating per loop).
2. Reads ``property_quota`` directly from the main report response (``return_property_quota=True``),
   eliminating the extra quota-check API call on every pagination page (~50% API reduction).
3. Exponential backoff retry on transient GA4 API failures.
4. Supports server-side ``IN_LIST`` filters for events and regional paths instead of client-side filtering.
"""

from __future__ import annotations

import logging
import os
import re
import time
from datetime import date
from functools import wraps
from typing import Any, Callable, Protocol, Sequence

try:
    from tenacity import retry, stop_after_attempt, wait_exponential
except ImportError:  # pragma: no cover - stdlib fallback
    def stop_after_attempt(n: int) -> int:
        return n

    def wait_exponential(multiplier: int = 1, min: int = 2, max: int = 30) -> tuple[int, int, int]:
        return (multiplier, min, max)

    def retry(stop: int = 4, wait: tuple[int, int, int] = (1, 2, 30)) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
            @wraps(fn)
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                for attempt in range(1, stop + 1):
                    try:
                        return fn(*args, **kwargs)
                    except Exception:
                        if attempt == stop:
                            raise
                        delay = min(wait[2], max(wait[1], wait[0] * (2 ** (attempt - 1))))
                        time.sleep(delay)
                raise RuntimeError("Unreachable")
            return wrapper
        return decorator

logger = logging.getLogger(__name__)

URL_ID_REGEX = re.compile(r"-(\d+(?:\.\d+)?)$")
ARTICLE_DECIMAL_ID_REGEX = re.compile(r"-(\d+\.\d+)$")


def extract_id_from_url(url_path: str | None, *, require_decimal: bool = False) -> str | None:
    """Extract numeric CMS article ID suffix (e.g., ``1.284910``) from a URL path."""
    if not url_path:
        return None
    pattern = ARTICLE_DECIMAL_ID_REGEX if require_decimal else URL_ID_REGEX
    match = pattern.search(str(url_path).strip().rstrip("/"))
    return match.group(1) if match else None


def clean_ga4_title(raw_title: Any) -> str:
    """Strip GA4 serialization artifacts and surrounding quotes from titles."""
    if not isinstance(raw_title, str):
        return ""
    return raw_title.replace("value: ", "").strip().strip('"')


class GA4DataSource(Protocol):
    """Protocol implemented by both the live GA4 API client and the synthetic demo generator."""

    def fetch_article_audience(self, property_id: str, start_dt: date, end_dt: date) -> list[dict[str, Any]]: ...

    def fetch_home_cities(self, property_id: str, start_dt: date, end_dt: date) -> list[dict[str, Any]]: ...

    def fetch_home_regions(
        self, property_id: str, start_dt: date, end_dt: date, regional_paths: Sequence[str]
    ) -> list[dict[str, Any]]: ...

    def fetch_article_events(
        self, property_id: str, start_dt: date, end_dt: date, event_names: Sequence[str]
    ) -> list[dict[str, Any]]: ...

    def fetch_monthly_site_kpis(
        self,
        property_id: str,
        start_dt: date,
        end_dt: date,
        web_stories_fragment: str,
    ) -> dict[str, Any]: ...

    def fetch_video_plays(
        self,
        property_id: str,
        start_dt: date,
        end_dt: date,
        allowed_hostnames: Sequence[str],
    ) -> list[dict[str, Any]]: ...


class LiveGA4Client:
    """Production Google Analytics Data API v1beta client with pagination & quota logging."""

    def __init__(self, page_limit: int = 10000) -> None:
        cred_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "").strip()
        if cred_path:
            os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = cred_path.replace("\\", "/")

        from google.analytics.data_v1beta import BetaAnalyticsDataClient

        self.client = BetaAnalyticsDataClient()
        self.page_limit = page_limit

    @retry(stop=stop_after_attempt(4), wait=wait_exponential(multiplier=1, min=2, max=30))
    def _run_report(self, request: Any) -> Any:
        return self.client.run_report(request)

    @staticmethod
    def _log_quota(response: Any, label: str) -> None:
        quota = getattr(response, "property_quota", None)
        if quota:
            logger.info(
                "[GA4 Quota %s] day=%s/%s remaining | hour=%s/%s remaining",
                label,
                quota.tokens_per_day.consumed,
                quota.tokens_per_day.remaining,
                quota.tokens_per_hour.consumed,
                quota.tokens_per_hour.remaining,
            )

    def _paginate(self, request: Any, label: str) -> list[Any]:
        all_rows: list[Any] = []
        offset = 0
        page = 0
        while True:
            page += 1
            request.limit = self.page_limit
            request.offset = offset
            request.return_property_quota = True
            response = self._run_report(request)
            self._log_quota(response, f"{label} p{page}")
            rows = list(response.rows)
            if not rows:
                break
            all_rows.extend(rows)
            if len(rows) < self.page_limit:
                break
            offset += self.page_limit
        return all_rows

    def fetch_article_audience(
        self, property_id: str, start_dt: date, end_dt: date
    ) -> list[dict[str, Any]]:
        from google.analytics.data_v1beta.types import DateRange, Dimension, Metric, RunReportRequest

        metrics = [
            "screenPageViews",
            "userEngagementDuration",
            "totalUsers",
            "scrolledUsers",
            "activeUsers",
            "sessions",
            "engagedSessions",
        ]
        req = RunReportRequest(
            property=f"properties/{property_id}",
            dimensions=[Dimension(name="pagePath")],
            metrics=[Metric(name=m) for m in metrics],
            date_ranges=[DateRange(start_date=str(start_dt), end_date=str(end_dt))],
        )
        rows = self._paginate(req, f"articles:{property_id}")
        return [
            {
                "page_path": row.dimension_values[0].value,
                "screen_page_views": int(float(row.metric_values[0].value or 0)),
                "user_engagement_duration": int(float(row.metric_values[1].value or 0)),
                "total_users": int(float(row.metric_values[2].value or 0)),
                "scrolled_users": int(float(row.metric_values[3].value or 0)),
                "active_users": int(float(row.metric_values[4].value or 0)),
                "sessions": int(float(row.metric_values[5].value or 0)),
                "engaged_sessions": int(float(row.metric_values[6].value or 0)),
            }
            for row in rows
        ]

    def fetch_home_cities(
        self, property_id: str, start_dt: date, end_dt: date
    ) -> list[dict[str, Any]]:
        from google.analytics.data_v1beta.types import (
            DateRange,
            Dimension,
            Filter,
            FilterExpression,
            Metric,
            RunReportRequest,
        )

        req = RunReportRequest(
            property=f"properties/{property_id}",
            dimensions=[Dimension(name="city"), Dimension(name="region")],
            metrics=[
                Metric(name="screenPageViews"),
                Metric(name="sessions"),
                Metric(name="totalUsers"),
            ],
            date_ranges=[DateRange(start_date=str(start_dt), end_date=str(end_dt))],
            dimension_filter=FilterExpression(
                filter=Filter(
                    field_name="unifiedPagePathScreen",
                    string_filter=Filter.StringFilter(
                        value="/", match_type=Filter.StringFilter.MatchType.EXACT
                    ),
                )
            ),
        )
        rows = self._paginate(req, f"home_cities:{property_id}")
        return [
            {
                "city": row.dimension_values[0].value or "(not set)",
                "region": row.dimension_values[1].value or "",
                "screen_page_views": int(float(row.metric_values[0].value or 0)),
                "sessions": int(float(row.metric_values[1].value or 0)),
                "total_users": int(float(row.metric_values[2].value or 0)),
            }
            for row in rows
        ]

    def fetch_home_regions(
        self, property_id: str, start_dt: date, end_dt: date, regional_paths: Sequence[str]
    ) -> list[dict[str, Any]]:
        """Single server-side IN_LIST query replacing N separate regional API calls."""
        from google.analytics.data_v1beta.types import (
            DateRange,
            Dimension,
            Filter,
            FilterExpression,
            Metric,
            RunReportRequest,
        )

        req = RunReportRequest(
            property=f"properties/{property_id}",
            dimensions=[
                Dimension(name="city"),
                Dimension(name="region"),
                Dimension(name="unifiedPagePathScreen"),
            ],
            metrics=[
                Metric(name="screenPageViews"),
                Metric(name="sessions"),
                Metric(name="totalUsers"),
            ],
            date_ranges=[DateRange(start_date=str(start_dt), end_date=str(end_dt))],
            dimension_filter=FilterExpression(
                filter=Filter(
                    field_name="unifiedPagePathScreen",
                    in_list_filter=Filter.InListFilter(
                        values=list(regional_paths), case_sensitive=False
                    ),
                )
            ),
        )
        rows = self._paginate(req, f"home_regions:{property_id}")
        return [
            {
                "city": row.dimension_values[0].value or "(not set)",
                "region": row.dimension_values[1].value or "",
                "unified_page_path": row.dimension_values[2].value or "",
                "screen_page_views": int(float(row.metric_values[0].value or 0)),
                "sessions": int(float(row.metric_values[1].value or 0)),
                "total_users": int(float(row.metric_values[2].value or 0)),
            }
            for row in rows
        ]

    def fetch_article_events(
        self, property_id: str, start_dt: date, end_dt: date, event_names: Sequence[str]
    ) -> list[dict[str, Any]]:
        """Uses server-side eventName IN_LIST filter to avoid downloading noise events."""
        from google.analytics.data_v1beta.types import (
            DateRange,
            Dimension,
            Filter,
            FilterExpression,
            Metric,
            RunReportRequest,
        )

        req = RunReportRequest(
            property=f"properties/{property_id}",
            dimensions=[
                Dimension(name="pagePath"),
                Dimension(name="pageTitle"),
                Dimension(name="eventName"),
            ],
            metrics=[Metric(name="eventCount")],
            date_ranges=[DateRange(start_date=str(start_dt), end_date=str(end_dt))],
            dimension_filter=FilterExpression(
                filter=Filter(
                    field_name="eventName",
                    in_list_filter=Filter.InListFilter(values=list(event_names)),
                )
            ),
        )
        rows = self._paginate(req, f"events:{property_id}")
        return [
            {
                "page_path": row.dimension_values[0].value,
                "page_title": row.dimension_values[1].value,
                "event_name": row.dimension_values[2].value,
                "event_count": int(float(row.metric_values[0].value or 0)),
            }
            for row in rows
        ]

    def fetch_monthly_site_kpis(
        self,
        property_id: str,
        start_dt: date,
        end_dt: date,
        web_stories_fragment: str,
    ) -> dict[str, Any]:
        from google.analytics.data_v1beta.types import (
            DateRange,
            Dimension,
            Filter,
            FilterExpression,
            FilterExpressionList,
            Metric,
            RunReportRequest,
        )

        date_range = DateRange(start_date=str(start_dt), end_date=str(end_dt))
        general_req = RunReportRequest(
            property=f"properties/{property_id}",
            metrics=[
                Metric(name="sessions"),
                Metric(name="totalUsers"),
                Metric(name="activeUsers"),
                Metric(name="newUsers"),
                Metric(name="userEngagementDuration"),
                Metric(name="averageSessionDuration"),
                Metric(name="screenPageViews"),
                Metric(name="screenPageViewsPerUser"),
            ],
            date_ranges=[date_range],
            return_property_quota=True,
        )
        general_res = self._run_report(general_req)
        self._log_quota(general_res, f"monthly_general:{start_dt:%Y-%m}")

        if general_res.rows:
            mv = general_res.rows[0].metric_values
            sessions = int(float(mv[0].value or 0))
            total_users = int(float(mv[1].value or 0))
            active_users = int(float(mv[2].value or 0))
            new_users = int(float(mv[3].value or 0))
            engagement_sec = int(float(mv[4].value or 0))
            avg_session_sec = round(float(mv[5].value or 0.0), 2)
            total_views = int(float(mv[6].value or 0))
            pv_per_user = round(float(mv[7].value or 0.0), 4)
        else:
            sessions = total_users = active_users = new_users = engagement_sec = total_views = 0
            avg_session_sec = pv_per_user = 0.0

        target_events = ["page_view", "screen_view", "video_play"]
        events_req = RunReportRequest(
            property=f"properties/{property_id}",
            dimensions=[Dimension(name="eventName")],
            metrics=[Metric(name="eventCount")],
            date_ranges=[date_range],
            dimension_filter=FilterExpression(
                filter=Filter(
                    field_name="eventName",
                    in_list_filter=Filter.InListFilter(values=target_events),
                )
            ),
            return_property_quota=True,
        )
        events_res = self._run_report(events_req)
        self._log_quota(events_res, f"monthly_events:{start_dt:%Y-%m}")
        counts = {ev: 0 for ev in target_events}
        for row in events_res.rows:
            ev = row.dimension_values[0].value
            if ev in counts:
                counts[ev] = int(float(row.metric_values[0].value or 0))

        ws_req = RunReportRequest(
            property=f"properties/{property_id}",
            metrics=[Metric(name="eventCount")],
            date_ranges=[date_range],
            dimension_filter=FilterExpression(
                and_group=FilterExpressionList(
                    expressions=[
                        FilterExpression(
                            filter=Filter(
                                field_name="eventName",
                                string_filter=Filter.StringFilter(
                                    value="page_view",
                                    match_type=Filter.StringFilter.MatchType.EXACT,
                                ),
                            )
                        ),
                        FilterExpression(
                            filter=Filter(
                                field_name="pagePath",
                                string_filter=Filter.StringFilter(
                                    value=web_stories_fragment,
                                    match_type=Filter.StringFilter.MatchType.CONTAINS,
                                    case_sensitive=False,
                                ),
                            )
                        ),
                    ]
                )
            ),
            return_property_quota=True,
        )
        ws_res = self._run_report(ws_req)
        self._log_quota(ws_res, f"monthly_stories:{start_dt:%Y-%m}")
        web_stories_pv = (
            int(float(ws_res.rows[0].metric_values[0].value or 0)) if ws_res.rows else 0
        )

        return {
            "page_view": counts["page_view"],
            "screen_view": counts["screen_view"],
            "video_play": counts["video_play"],
            "page_view_web_stories": web_stories_pv,
            "total_views": total_views,
            "sessions": sessions,
            "total_users": total_users,
            "active_users": active_users,
            "new_users": new_users,
            "total_engagement_sec": engagement_sec,
            "avg_session_duration_sec": avg_session_sec,
            "pageviews_per_user": pv_per_user,
        }

    def fetch_video_plays(
        self,
        property_id: str,
        start_dt: date,
        end_dt: date,
        allowed_hostnames: Sequence[str],
    ) -> list[dict[str, Any]]:
        from google.analytics.data_v1beta.types import (
            DateRange,
            Dimension,
            Filter,
            FilterExpression,
            FilterExpressionList,
            Metric,
            RunReportRequest,
        )

        req = RunReportRequest(
            property=f"properties/{property_id}",
            dimensions=[
                Dimension(name="date"),
                Dimension(name="hostName"),
                Dimension(name="pagePath"),
                Dimension(name="pageTitle"),
            ],
            metrics=[Metric(name="eventCount")],
            date_ranges=[DateRange(start_date=str(start_dt), end_date=str(end_dt))],
            dimension_filter=FilterExpression(
                and_group=FilterExpressionList(
                    expressions=[
                        FilterExpression(
                            filter=Filter(
                                field_name="eventName",
                                string_filter=Filter.StringFilter(
                                    value="video_play",
                                    match_type=Filter.StringFilter.MatchType.EXACT,
                                ),
                            )
                        ),
                        FilterExpression(
                            filter=Filter(
                                field_name="hostName",
                                in_list_filter=Filter.InListFilter(
                                    values=list(allowed_hostnames), case_sensitive=False
                                ),
                            )
                        ),
                    ]
                )
            ),
        )
        rows = self._paginate(req, f"videos:{start_dt}..{end_dt}")
        return [
            {
                "raw_date": row.dimension_values[0].value,
                "host_name": row.dimension_values[1].value,
                "page_path": row.dimension_values[2].value,
                "page_title": row.dimension_values[3].value,
                "plays": int(float(row.metric_values[0].value or 0)),
            }
            for row in rows
        ]
