"""Stage 3: CMS Metadata + NLP Sentiment + HR Author Enrichment -> ``processed_cms_daily``.

Extracts daily published articles from the CMS data warehouse (or synthetic demo source),
standardizes editorial sections, classifies headline sentiment (BERT or Lexicon backend),
resolves multi-author bylines against the HR payroll roster via pre-indexed fuzzy matching,
and performs chunked ID-based idempotent replacement.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Any, Protocol, Sequence

from editorial_pipeline.config import COLUMN_OVERRIDES, PipelineConfig, SECTION_PATH_RULES
from editorial_pipeline.db import WarehouseDB
from editorial_pipeline.enrichment.authors import enrich_article_authors
from editorial_pipeline.enrichment.sentiment import (
    SentimentClassifier,
    build_sentiment_classifier,
    clean_headline_text,
)

logger = logging.getLogger(__name__)

TABLE_NAME = "processed_cms_daily"
COLUMNS = (
    "id",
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


class CMSAndHRSource(Protocol):
    def fetch_cms_articles(self, target_date: date) -> list[dict[str, Any]]: ...
    def fetch_hr_staff_names(self) -> list[str]: ...


def standardize_section(section_raw: str, url_path: str) -> str:
    """Classify article into standardized taxonomy using column overrides then URL path rules."""
    raw = (section_raw or "").strip()
    if raw in COLUMN_OVERRIDES:
        return COLUMN_OVERRIDES[raw]

    lower_path = (url_path or "").lower()
    for fragment, canonical in SECTION_PATH_RULES:
        if fragment in lower_path:
            return canonical
    return raw if raw and raw.upper() not in {"NULO", "OUTRO"} else "Outros"


class SQLServerCMSAndHRSource:
    """Production CMS + HR SQL Server reader using parameterized SARGable queries."""

    def __init__(self, config: PipelineConfig, db: WarehouseDB) -> None:
        self.config = config
        self.db = db

    def fetch_cms_articles(self, target_date: date) -> list[dict[str, Any]]:
        next_day = target_date + timedelta(days=1)
        query = """
            SELECT id, section_raw, title, published_at, author, url_path
            FROM dbo.CMS_ARTICLES_STAGING
            WHERE section_raw NOT IN ('Infomercial', 'NULO')
              AND published_at >= ?
              AND published_at < ?
        """
        return self.db.query_dicts(
            query,
            params=[f"{target_date} 00:00:00", f"{next_day} 00:00:00"],
            server=self.config.db.sql_server_cms,
            database=self.config.db.sql_database_cms,
        )

    def fetch_hr_staff_names(self) -> list[str]:
        query = """
            SELECT DISTINCT employee_name
            FROM dbo.HR_MONTHLY_PAYROLL
            WHERE record_type = 'ACTUAL'
              AND cost_category = 'SALARIES'
              AND fiscal_year >= YEAR(GETDATE())
              AND department = 'EDITORIAL'
        """
        rows = self.db.query_dicts(
            query,
            server=self.config.db.sql_server_hr,
            database=self.config.db.sql_database_hr,
        )
        return [str(r["employee_name"]) for r in rows if r.get("employee_name")]


def run_cms_enrichment_etl(
    config: PipelineConfig,
    db: WarehouseDB,
    cms_hr_source: CMSAndHRSource,
    target_date: date | None = None,
    sentiment_classifier: SentimentClassifier | None = None,
) -> dict[str, Any]:
    day = target_date or config.yesterday()
    raw_articles = cms_hr_source.fetch_cms_articles(day)
    if not raw_articles:
        logger.warning("[%s] No CMS articles found for %s.", TABLE_NAME, day)
        return {"table": TABLE_NAME, "date": str(day), "rows_loaded": 0, "unique_articles": 0}

    # Filter out Infomercial / NULO and empty headlines
    valid_articles: list[dict[str, Any]] = []
    for art in raw_articles:
        section_raw = str(art.get("section_raw") or "").strip()
        if section_raw.lower() in {"infomercial", "nulo"}:
            continue
        title = str(art.get("title") or "").strip()
        if not clean_headline_text(title):
            continue
        url_path = str(art.get("url_path") or "").strip()
        valid_articles.append(
            {
                "id": str(art["id"]).strip(),
                "section_raw": section_raw,
                "title": title,
                "published_at": art["published_at"],
                "author": str(art.get("author") or "").strip(),
                "url_path": url_path,
                "section_standardized": standardize_section(section_raw, url_path),
            }
        )

    if not valid_articles:
        logger.warning("[%s] All CMS articles filtered out for %s.", TABLE_NAME, day)
        return {"table": TABLE_NAME, "date": str(day), "rows_loaded": 0, "unique_articles": 0}

    classifier = sentiment_classifier or build_sentiment_classifier(config.enrichment)
    predictions = classifier.predict_batch([a["title"] for a in valid_articles])
    for art, label in zip(valid_articles, predictions):
        art["predicted_sentiment"] = label

    hr_names: Sequence[str] = cms_hr_source.fetch_hr_staff_names()
    enriched = enrich_article_authors(valid_articles, hr_names, config.enrichment)

    if not enriched:
        logger.warning("[%s] No valid enriched author rows for %s.", TABLE_NAME, day)
        return {"table": TABLE_NAME, "date": str(day), "rows_loaded": 0, "unique_articles": 0}

    unique_ids = sorted({row["id"] for row in enriched})
    loaded = db.replace_by_ids(TABLE_NAME, "id", unique_ids, COLUMNS, enriched)
    return {
        "table": TABLE_NAME,
        "date": str(day),
        "rows_loaded": loaded,
        "unique_articles": len(unique_ids),
    }
