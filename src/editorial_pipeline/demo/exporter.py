"""Analytical SQL exporter transforming the populated SQLite warehouse into dashboard JSON.

Reads real pipeline outputs from all 8 warehouse tables + the latest observability
``last_run.json`` snapshot and writes:
- ``docs/data/dashboard_data.json`` (fetched on GitHub Pages / HTTP servers)
- ``docs/data/dashboard_data.js`` (``window.__DASHBOARD_DATA__`` fallback for ``file://``)
"""

from __future__ import annotations

import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Any

from editorial_pipeline.config import DEFAULT_OUTLETS, EVENT_NAME_TO_COLUMN, PipelineConfig
from editorial_pipeline.db import WarehouseDB

logger = logging.getLogger(__name__)


def _query_all(db: WarehouseDB, sql: str) -> list[dict[str, Any]]:
    return db.query_dicts(sql)


def export_dashboard_data(
    config: PipelineConfig,
    db: WarehouseDB,
    output_dir: Path,
    *,
    last_run_payload: dict[str, Any] | None = None,
) -> Path:
    """Query analytical summaries from SQLite and export JSON + JS bundle for docs/."""
    output_dir.mkdir(parents=True, exist_ok=True)

    # 1) Monthly deduplicated KPIs
    monthly_kpis = _query_all(
        db,
        """
        SELECT
            year_month,
            collection_start_date,
            collection_end_date,
            is_month_closed,
            page_view,
            screen_view,
            video_play,
            page_view_web_stories,
            total_views,
            sessions,
            total_users,
            active_users,
            new_users,
            avg_engagement_active_user_sec,
            avg_session_duration_sec,
            pageviews_per_user
        FROM ga4_site_monthly
        ORDER BY year_month ASC
        """,
    )

    # 2) Daily editorial trend (deduplicated per article/day so multi-author articles aren't double-counted!)
    daily_trend = _query_all(
        db,
        """
        WITH article_day AS (
            SELECT
                id,
                start_date_ga4 AS day,
                MAX(screen_page_views) AS views,
                MAX(total_users) AS users,
                MAX(active_users) AS active_users,
                MAX(scrolled_users) AS scrolled_users,
                MAX(user_engagement_duration) AS eng_sec,
                MAX(is_internal_content) AS is_internal,
                MAX(predicted_sentiment) AS sentiment,
                MAX(section_standardized) AS section
            FROM processed_ga4_cms_daily
            GROUP BY id, start_date_ga4
        )
        SELECT
            day,
            COUNT(*) AS active_articles,
            SUM(views) AS views,
            SUM(users) AS users,
            SUM(CASE WHEN is_internal = 1 THEN views ELSE 0 END) AS internal_views,
            SUM(CASE WHEN is_internal = 0 THEN views ELSE 0 END) AS external_views,
            SUM(CASE WHEN sentiment = 'positive' THEN views ELSE 0 END) AS positive_views,
            SUM(CASE WHEN sentiment = 'negative' THEN views ELSE 0 END) AS negative_views,
            ROUND(100.0 * SUM(scrolled_users) / MAX(1, SUM(users)), 1) AS scroll_rate_pct,
            ROUND(1.0 * SUM(eng_sec) / MAX(1, SUM(active_users)), 1) AS avg_eng_sec
        FROM article_day
        GROUP BY day
        ORDER BY day ASC
        """,
    )

    # 3) Section performance x Sentiment x Internal share x Subscriptions
    section_performance = _query_all(
        db,
        """
        WITH article_day AS (
            SELECT
                g.id,
                g.start_date_ga4 AS day,
                MAX(g.section_standardized) AS section,
                MAX(g.predicted_sentiment) AS sentiment,
                MAX(g.is_internal_content) AS is_internal,
                MAX(g.screen_page_views) AS views,
                MAX(g.total_users) AS users,
                MAX(g.active_users) AS active_users,
                MAX(g.scrolled_users) AS scrolled_users,
                MAX(g.user_engagement_duration) AS eng_sec
            FROM processed_ga4_cms_daily g
            GROUP BY g.id, g.start_date_ga4
        ),
        event_article_day AS (
            SELECT
                id,
                start_date_ga4 AS day,
                (click_subscription + subscribe_sidebar_cta + subscribe_menu_cta) AS sub_clicks,
                newsletter_submit,
                share,
                article_audio_play,
                article_audio_ended
            FROM ga4_events_daily
        )
        SELECT
            a.section,
            COUNT(DISTINCT a.id) AS articles,
            SUM(a.views) AS views,
            SUM(a.users) AS users,
            ROUND(1.0 * SUM(a.eng_sec) / MAX(1, SUM(a.active_users)), 1) AS avg_eng_sec,
            ROUND(100.0 * SUM(a.scrolled_users) / MAX(1, SUM(a.users)), 1) AS scroll_rate_pct,
            ROUND(100.0 * SUM(CASE WHEN a.is_internal = 1 THEN a.views ELSE 0 END) / MAX(1, SUM(a.views)), 1) AS internal_share_pct,
            ROUND(100.0 * SUM(CASE WHEN a.sentiment = 'positive' THEN 1 ELSE 0 END) / MAX(1, COUNT(*)), 1) AS positive_share_pct,
            COALESCE(SUM(e.sub_clicks), 0) AS sub_clicks,
            COALESCE(SUM(e.newsletter_submit), 0) AS newsletter_submits,
            COALESCE(SUM(e.share), 0) AS shares,
            ROUND(1000.0 * COALESCE(SUM(e.sub_clicks), 0) / MAX(1, SUM(a.views)), 2) AS sub_clicks_per_1k_views
        FROM article_day a
        LEFT JOIN event_article_day e ON e.id = a.id AND e.day = a.day
        GROUP BY a.section
        ORDER BY views DESC
        """,
    )

    # 4) Sentiment vs Engagement deep-dive (by sentiment & section)
    sentiment_comparison = _query_all(
        db,
        """
        WITH article_day AS (
            SELECT
                g.id,
                g.start_date_ga4 AS day,
                MAX(g.predicted_sentiment) AS sentiment,
                MAX(g.section_standardized) AS section,
                MAX(g.screen_page_views) AS views,
                MAX(g.total_users) AS users,
                MAX(g.active_users) AS active_users,
                MAX(g.scrolled_users) AS scrolled_users,
                MAX(g.user_engagement_duration) AS eng_sec
            FROM processed_ga4_cms_daily g
            GROUP BY g.id, g.start_date_ga4
        ),
        event_article_day AS (
            SELECT
                id,
                start_date_ga4 AS day,
                (click_subscription + subscribe_sidebar_cta + subscribe_menu_cta) AS sub_clicks,
                share
            FROM ga4_events_daily
        )
        SELECT
            a.sentiment,
            COUNT(DISTINCT a.id) AS unique_articles,
            SUM(a.views) AS total_views,
            ROUND(1.0 * SUM(a.views) / MAX(1, COUNT(DISTINCT a.id)), 0) AS avg_views_per_article,
            ROUND(1.0 * SUM(a.eng_sec) / MAX(1, SUM(a.active_users)), 1) AS avg_eng_sec,
            ROUND(100.0 * SUM(a.scrolled_users) / MAX(1, SUM(a.users)), 1) AS scroll_rate_pct,
            ROUND(1000.0 * COALESCE(SUM(e.sub_clicks), 0) / MAX(1, SUM(a.views)), 2) AS sub_clicks_per_1k_views,
            ROUND(1000.0 * COALESCE(SUM(e.share), 0) / MAX(1, SUM(a.views)), 2) AS shares_per_1k_views
        FROM article_day a
        LEFT JOIN event_article_day e ON e.id = a.id AND e.day = a.day
        GROUP BY a.sentiment
        ORDER BY a.sentiment DESC
        """,
    )

    # 5) Long-tail / Evergreen age cohort analysis (how old are articles generating traffic today?)
    long_tail_cohorts = _query_all(
        db,
        """
        WITH article_day AS (
            SELECT
                id,
                start_date_ga4 AS day,
                CAST(julianday(start_date_ga4) - julianday(substr(published_at, 1, 10)) AS INTEGER) AS age_days,
                MAX(screen_page_views) AS views,
                MAX(total_users) AS users,
                MAX(active_users) AS active_users,
                MAX(user_engagement_duration) AS eng_sec,
                MAX(scrolled_users) AS scrolled_users
            FROM processed_ga4_cms_daily
            GROUP BY id, start_date_ga4
        ),
        bucketed AS (
            SELECT
                CASE
                    WHEN age_days <= 1 THEN '0–1 day (Breaking)'
                    WHEN age_days <= 3 THEN '2–3 days (Recent)'
                    WHEN age_days <= 14 THEN '4–14 days (Mid-Tail)'
                    WHEN age_days <= 30 THEN '15–30 days (Long-Tail)'
                    ELSE '31+ days (Evergreen)'
                END AS cohort,
                CASE
                    WHEN age_days <= 1 THEN 1
                    WHEN age_days <= 3 THEN 2
                    WHEN age_days <= 14 THEN 3
                    WHEN age_days <= 30 THEN 4
                    ELSE 5
                END AS sort_order,
                views,
                users,
                active_users,
                eng_sec,
                scrolled_users
            FROM article_day
            WHERE age_days >= 0
        )
        SELECT
            cohort,
            SUM(views) AS views,
            ROUND(1.0 * SUM(eng_sec) / MAX(1, SUM(active_users)), 1) AS avg_eng_sec,
            ROUND(100.0 * SUM(scrolled_users) / MAX(1, SUM(users)), 1) AS scroll_rate_pct
        FROM bucketed
        GROUP BY cohort, sort_order
        ORDER BY sort_order ASC
        """,
    )

    # 6) Author leaderboard (fractional credit = views / author_count for fair multi-author attribution!)
    author_leaderboard = _query_all(
        db,
        """
        SELECT
            g.author,
            MAX(g.matched_hr_name) AS matched_hr_name,
            MAX(g.is_staff_match) AS is_staff_match,
            MAX(g.is_internal_content) AS is_internal_content,
            ROUND(AVG(g.similarity_score), 1) AS avg_similarity,
            COUNT(DISTINCT g.id) AS articles,
            ROUND(SUM(1.0 * g.screen_page_views / MAX(1, g.author_count)), 0) AS attributed_views,
            SUM(g.screen_page_views) AS gross_views,
            ROUND(1.0 * SUM(g.user_engagement_duration) / MAX(1, SUM(g.active_users)), 1) AS avg_eng_sec,
            ROUND(100.0 * SUM(g.scrolled_users) / MAX(1, SUM(g.total_users)), 1) AS scroll_rate_pct,
            ROUND(100.0 * SUM(CASE WHEN g.predicted_sentiment = 'positive' THEN 1 ELSE 0 END) / MAX(1, COUNT(*)), 1) AS positive_pct,
            (
                SELECT section_standardized
                FROM processed_ga4_cms_daily g2
                WHERE g2.author = g.author
                GROUP BY section_standardized
                ORDER BY COUNT(*) DESC
                LIMIT 1
            ) AS primary_section
        FROM processed_ga4_cms_daily g
        GROUP BY g.author
        ORDER BY attributed_views DESC
        LIMIT 25
        """,
    )

    # 7) Top articles (filterable in UI by section / sentiment / authorship)
    top_articles = _query_all(
        db,
        """
        WITH art_agg AS (
            SELECT
                id,
                MAX(title) AS title,
                MAX(section_standardized) AS section,
                MAX(substr(published_at, 1, 10)) AS published_date,
                MAX(predicted_sentiment) AS sentiment,
                MAX(is_internal_content) AS is_internal,
                MAX(author_count) AS author_count,
                GROUP_CONCAT(DISTINCT author) AS authors
            FROM processed_cms_daily
            GROUP BY id
        ),
        ga4_agg AS (
            SELECT
                id,
                SUM(screen_page_views) AS views,
                SUM(total_users) AS users,
                SUM(active_users) AS active_users,
                SUM(scrolled_users) AS scrolled_users,
                SUM(user_engagement_duration) AS eng_sec,
                COUNT(DISTINCT start_date_ga4) AS active_days
            FROM raw_ga4_daily
            GROUP BY id
        ),
        ev_agg AS (
            SELECT
                id,
                SUM(click_subscription + subscribe_sidebar_cta + subscribe_menu_cta) AS sub_clicks,
                SUM(share) AS shares,
                SUM(newsletter_submit) AS newsletter_submits
            FROM ga4_events_daily
            GROUP BY id
        )
        SELECT
            a.id,
            a.title,
            a.section,
            a.published_date,
            a.sentiment,
            a.is_internal,
            a.author_count,
            a.authors,
            g.views,
            g.users,
            g.active_days,
            ROUND(1.0 * g.eng_sec / MAX(1, g.active_users), 1) AS avg_eng_sec,
            ROUND(100.0 * g.scrolled_users / MAX(1, g.users), 1) AS scroll_rate_pct,
            COALESCE(e.sub_clicks, 0) AS sub_clicks,
            COALESCE(e.shares, 0) AS shares,
            COALESCE(e.newsletter_submits, 0) AS newsletter_submits
        FROM art_agg a
        INNER JOIN ga4_agg g ON g.id = a.id
        LEFT JOIN ev_agg e ON e.id = a.id
        ORDER BY g.views DESC
        LIMIT 80
        """,
    )

    # 8) Interaction & conversion events summary
    event_sums_sql = ", ".join(f"SUM({col}) AS {col}" for col in EVENT_NAME_TO_COLUMN.values())
    event_totals_row = _query_all(db, f"SELECT {event_sums_sql} FROM ga4_events_daily")
    event_totals = event_totals_row[0] if event_totals_row else {}

    # 9) Videos: embed vs direct + top videos
    video_summary = _query_all(
        db,
        """
        SELECT
            platform_origin,
            COUNT(DISTINCT video_id) AS unique_videos,
            SUM(video_play_total) AS total_plays,
            SUM(video_play_embed) AS embed_plays,
            SUM(video_play_direct) AS direct_plays
        FROM ga4_videos_daily
        GROUP BY platform_origin
        ORDER BY total_plays DESC
        """,
    )
    video_daily = _query_all(
        db,
        """
        SELECT
            ga4_date AS day,
            SUM(video_play_embed) AS embed_plays,
            SUM(video_play_direct) AS direct_plays,
            SUM(video_play_total) AS total_plays
        FROM ga4_videos_daily
        GROUP BY ga4_date
        ORDER BY ga4_date ASC
        """,
    )
    top_videos = _query_all(
        db,
        """
        SELECT
            video_id,
            video_title,
            platform_origin,
            host_name,
            video_url,
            SUM(video_play_total) AS total_plays,
            SUM(video_play_embed) AS embed_plays,
            SUM(video_play_direct) AS direct_plays,
            ROUND(100.0 * SUM(video_play_embed) / MAX(1, SUM(video_play_total)), 1) AS embed_share_pct
        FROM ga4_videos_daily
        GROUP BY video_id, video_title, platform_origin, host_name, video_url
        ORDER BY total_plays DESC
        LIMIT 12
        """,
    )

    # 10) Geography: cities by outlet & regional portal pages
    outlets_geo = _query_all(
        db,
        """
        SELECT
            property_id,
            SUM(screen_page_views) AS views,
            SUM(sessions) AS sessions,
            SUM(total_users) AS users
        FROM home_ga4_cities
        GROUP BY property_id
        ORDER BY views DESC
        """,
    )
    for row in outlets_geo:
        info = DEFAULT_OUTLETS.get(row["property_id"], {})
        row["outlet_name"] = info.get("name", row["property_id"])
        row["domain"] = info.get("domain", "")

    top_cities = _query_all(
        db,
        """
        SELECT
            city,
            region,
            SUM(screen_page_views) AS views,
            SUM(sessions) AS sessions,
            SUM(total_users) AS users
        FROM home_ga4_cities
        GROUP BY city, region
        ORDER BY views DESC
        LIMIT 15
        """,
    )
    regional_portals = _query_all(
        db,
        """
        SELECT
            unified_page_path AS regional_path,
            SUM(screen_page_views) AS views,
            SUM(sessions) AS sessions,
            SUM(total_users) AS users,
            COUNT(DISTINCT city) AS cities_reached
        FROM home_ga4_regions
        GROUP BY unified_page_path
        ORDER BY views DESC
        """,
    )

    # 11) Warehouse row counts for observability panel
    table_counts = {}
    for tbl in (
        "raw_ga4_daily",
        "home_ga4_cities",
        "processed_cms_daily",
        "processed_ga4_cms_daily",
        "home_ga4_regions",
        "ga4_events_daily",
        "ga4_site_monthly",
        "ga4_videos_daily",
    ):
        res = _query_all(db, f"SELECT COUNT(*) AS n FROM {tbl}")
        table_counts[tbl] = int(res[0]["n"]) if res else 0

    # Summary headline KPIs across the loaded daily window
    total_article_views = sum(r["views"] for r in daily_trend)
    total_internal_views = sum(r["internal_views"] for r in daily_trend)
    total_sub_clicks = (
        int(event_totals.get("click_subscription") or 0)
        + int(event_totals.get("subscribe_sidebar_cta") or 0)
        + int(event_totals.get("subscribe_menu_cta") or 0)
    )
    total_video_plays = sum(r["total_plays"] for r in video_summary)

    payload: dict[str, Any] = {
        "generated_at": datetime.now(config.tz).isoformat(timespec="seconds"),
        "brand": {
            "group": "Horizonte Media Group (Synthetic Demo)",
            "flagship": "Diário Horizonte",
            "outlets": DEFAULT_OUTLETS,
        },
        "window": {
            "start_date": daily_trend[0]["day"] if daily_trend else None,
            "end_date": daily_trend[-1]["day"] if daily_trend else None,
            "days": len(daily_trend),
        },
        "headline_kpis": {
            "total_article_views": total_article_views,
            "internal_share_pct": round(100.0 * total_internal_views / max(1, total_article_views), 1),
            "unique_articles_tracked": table_counts.get("processed_cms_daily", 0),
            "total_subscription_clicks": total_sub_clicks,
            "total_newsletter_submits": int(event_totals.get("newsletter_submit") or 0),
            "total_video_plays": total_video_plays,
            "avg_engagement_sec": round(
                sum(r["avg_eng_sec"] for r in daily_trend) / max(1, len(daily_trend)), 1
            ),
            "avg_scroll_rate_pct": round(
                sum(r["scroll_rate_pct"] for r in daily_trend) / max(1, len(daily_trend)), 1
            ),
        },
        "monthly_kpis": monthly_kpis,
        "daily_trend": daily_trend,
        "section_performance": section_performance,
        "sentiment_comparison": sentiment_comparison,
        "long_tail_cohorts": long_tail_cohorts,
        "author_leaderboard": author_leaderboard,
        "top_articles": top_articles,
        "event_totals": event_totals,
        "video_summary": video_summary,
        "video_daily": video_daily,
        "top_videos": top_videos,
        "outlets_geo": outlets_geo,
        "top_cities": top_cities,
        "regional_portals": regional_portals,
        "warehouse_tables": table_counts,
        "pipeline_run": last_run_payload or {},
    }

    json_path = output_dir / "dashboard_data.json"
    json_str = json.dumps(payload, ensure_ascii=False, indent=2)
    json_path.write_text(json_str + "\n", encoding="utf-8")

    js_path = output_dir / "dashboard_data.js"
    js_path.write_text(f"window.__DASHBOARD_DATA__ = {json_str};\n", encoding="utf-8")

    logger.info("Exported dashboard dataset to %s (%d bytes).", json_path, len(json_str))
    return json_path
