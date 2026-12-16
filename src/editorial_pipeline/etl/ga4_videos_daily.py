"""Stage 8: Daily video playback ETL with ``/embed/`` canonicalization -> ``ga4_videos_daily``.

Collects ``video_play`` events over a rolling lookback window (default D-3..D-1) across
production video and article hostnames, canonicalizes iframe embed paths
(``/embed/<slug>-<id>`` -> ``https://<video_host>/<slug>-<id>``), splits plays into
``video_play_embed`` vs. ``video_play_direct``, and replaces generic section titles with
either the highest-traffic real title across the window or a humanized slug fallback.
"""

from __future__ import annotations

import calendar
import logging
import re
from datetime import date, datetime, timedelta
from typing import Any

from editorial_pipeline.config import GENERIC_VIDEO_TITLES, PipelineConfig
from editorial_pipeline.db import WarehouseDB
from editorial_pipeline.ga4_client import GA4DataSource

logger = logging.getLogger(__name__)

TABLE_NAME = "ga4_videos_daily"
COLUMNS = (
    "property_id",
    "ga4_date",
    "host_name",
    "video_id",
    "platform_origin",
    "video_slug",
    "video_url",
    "video_title",
    "video_play_total",
    "video_play_embed",
    "video_play_direct",
    "updated_at",
)


def clean_video_title(raw_title: str, brand_suffix: str = "Diário Horizonte") -> str:
    if not raw_title or raw_title.strip() == "(not set)":
        return ""
    pattern = rf"\s*\|\s*(?:Vídeos\s*\|\s*)?{re.escape(brand_suffix)}\s*$"
    cleaned = re.sub(pattern, "", raw_title.strip(), flags=re.IGNORECASE)
    return cleaned.strip()[:350]


def is_generic_title(title: str) -> bool:
    return title.strip().lower() in GENERIC_VIDEO_TITLES


def title_from_path(canonical_path: str) -> str:
    path_clean = canonical_path.strip("/")
    if not path_clean:
        return "Sem título"
    slug = path_clean.split("/")[-1]
    slug = re.sub(r"-\d+(?:\.\d+)?$", "", slug)
    text = slug.replace("-", " ").strip()
    return (text[0].upper() + text[1:])[:350] if text else "Sem título"


def parse_video_metadata(
    raw_host: str,
    raw_path: str,
    *,
    video_portal_hostname: str = "videos.diariohorizonte.com.br",
) -> tuple[str, str, str, str, str, bool]:
    """Canonicalize host & path and return ``(host, origin, video_id, slug, url, is_embed)``."""
    host = (raw_host or "").strip().lower()
    path = (raw_path or "/").strip()
    if not path.startswith("/"):
        path = "/" + path

    is_embed = False
    if host == video_portal_hostname.lower():
        origin = "video_portal"
        if re.match(r"^/embed(?:/|$)", path, flags=re.IGNORECASE):
            is_embed = True
            canonical_path = (
                re.sub(r"^/embed(?=/|$)", "", path, count=1, flags=re.IGNORECASE) or "/"
            )
        else:
            canonical_path = path

        if len(canonical_path) > 1:
            canonical_path = canonical_path.rstrip("/")

        match = re.search(r"-(\d+)$", canonical_path)
        video_id = match.group(1) if match else canonical_path.lower()[:255]
    else:
        origin = "article_portal"
        canonical_path = path.rstrip("/") if len(path) > 1 else path
        match = re.search(r"-(\d+\.\d+)$", canonical_path)
        video_id = match.group(1) if match else canonical_path.lower()[:255]

    slug_video = canonical_path[:500]
    url_video = f"https://{host}{canonical_path}"[:600]
    return host, origin, video_id.strip().lower()[:255], slug_video, url_video, is_embed


def build_date_chunks(start_dt: date, end_dt: date) -> list[tuple[date, date]]:
    """Split long backfill ranges into monthly chunks for safe pagination and commits."""
    chunks: list[tuple[date, date]] = []
    cursor_dt = start_dt
    while cursor_dt <= end_dt:
        last_day = calendar.monthrange(cursor_dt.year, cursor_dt.month)[1]
        chunk_end = min(date(cursor_dt.year, cursor_dt.month, last_day), end_dt)
        chunks.append((cursor_dt, chunk_end))
        cursor_dt = chunk_end + timedelta(days=1)
    return chunks


def aggregate_video_rows(
    raw_rows: list[dict[str, Any]],
    *,
    property_id: str,
    video_portal_hostname: str,
    brand_suffix: str,
    now_local: datetime,
) -> list[dict[str, Any]]:
    """Canonicalize, aggregate embed vs. direct plays, and resolve best non-generic title."""
    aggregated: dict[tuple[date, str, str], dict[str, Any]] = {}
    best_title_by_video: dict[tuple[str, str], tuple[int, str]] = {}

    for row in raw_rows:
        plays = int(row.get("plays", 0))
        if plays <= 0:
            continue

        raw_date = str(row["raw_date"])
        ga4_date = (
            datetime.strptime(raw_date, "%Y%m%d").date()
            if len(raw_date) == 8 and raw_date.isdigit()
            else date.fromisoformat(raw_date[:10])
        )
        host, origin, video_id, slug, url, is_embed = parse_video_metadata(
            str(row.get("host_name", "")),
            str(row.get("page_path", "")),
            video_portal_hostname=video_portal_hostname,
        )

        cleaned_title = clean_video_title(str(row.get("page_title", "")), brand_suffix)
        valid_title = "" if is_generic_title(cleaned_title) else cleaned_title
        fallback_title = title_from_path(slug)

        video_key = (host, video_id)
        if valid_title:
            prev = best_title_by_video.get(video_key)
            if prev is None or plays > prev[0]:
                best_title_by_video[video_key] = (plays, valid_title)

        key = (ga4_date, host, video_id)
        if key not in aggregated:
            aggregated[key] = {
                "property_id": property_id,
                "ga4_date": ga4_date,
                "host_name": host,
                "video_id": video_id,
                "platform_origin": origin,
                "video_slug": slug,
                "video_url": url,
                "video_title": valid_title or fallback_title,
                "video_play_total": plays,
                "video_play_embed": plays if is_embed else 0,
                "video_play_direct": 0 if is_embed else plays,
                "updated_at": now_local,
                "_best_plays": plays if valid_title else -1,
            }
        else:
            rec = aggregated[key]
            rec["video_play_total"] += plays
            if is_embed:
                rec["video_play_embed"] += plays
            else:
                rec["video_play_direct"] += plays

            if valid_title and plays > rec["_best_plays"]:
                rec["video_title"] = valid_title
                rec["video_slug"] = slug
                rec["video_url"] = url
                rec["_best_plays"] = plays

    records: list[dict[str, Any]] = []
    for rec in aggregated.values():
        video_key = (rec["host_name"], rec["video_id"])
        if rec["_best_plays"] == -1 and video_key in best_title_by_video:
            rec["video_title"] = best_title_by_video[video_key][1]
        rec.pop("_best_plays", None)
        records.append(rec)

    return records


def run_ga4_videos_daily_etl(
    config: PipelineConfig,
    db: WarehouseDB,
    ga4: GA4DataSource,
    target_date: date | None = None,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
) -> dict[str, Any]:
    yesterday = target_date or config.yesterday()
    start_dt = start_date or (yesterday - timedelta(days=config.ga4.video_lookback_days - 1))
    end_dt = min(end_date, yesterday) if end_date else yesterday

    if start_dt > end_dt:
        return {"table": TABLE_NAME, "rows_loaded": 0, "chunks": 0}

    prop_id = config.ga4.primary_property_id
    now_local = config.now().replace(tzinfo=None, microsecond=0)
    chunks = build_date_chunks(start_dt, end_dt)
    total_loaded = 0

    for chunk_start, chunk_end in chunks:
        raw_rows = ga4.fetch_video_plays(
            prop_id, chunk_start, chunk_end, config.ga4.video_allowed_hostnames
        )
        records = aggregate_video_rows(
            raw_rows,
            property_id=prop_id,
            video_portal_hostname=config.ga4.video_portal_hostname,
            brand_suffix=config.ga4.brand_title_suffix,
            now_local=now_local,
        )
        total_loaded += db.replace_partition(
            TABLE_NAME,
            COLUMNS,
            records,
            f"DELETE FROM {TABLE_NAME} WHERE property_id = ? AND ga4_date BETWEEN ? AND ?",
            [prop_id, str(chunk_start), str(chunk_end)],
        )

    return {
        "table": TABLE_NAME,
        "start_date": str(start_dt),
        "end_date": str(end_dt),
        "rows_loaded": total_loaded,
        "chunks": len(chunks),
    }
