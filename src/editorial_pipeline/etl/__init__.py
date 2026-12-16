"""The eight idempotent ETL stages of the Editorial Analytics Pipeline."""

from editorial_pipeline.etl.cms_enrichment import run_cms_enrichment_etl
from editorial_pipeline.etl.ga4_articles import run_ga4_articles_etl
from editorial_pipeline.etl.ga4_events import run_ga4_events_etl
from editorial_pipeline.etl.ga4_home_cities import run_ga4_home_cities_etl
from editorial_pipeline.etl.ga4_home_regions import run_ga4_home_regions_etl
from editorial_pipeline.etl.ga4_site_monthly import run_ga4_site_monthly_etl
from editorial_pipeline.etl.ga4_videos_daily import run_ga4_videos_daily_etl
from editorial_pipeline.etl.join_ga4_cms import run_join_ga4_cms_etl

__all__ = [
    "run_cms_enrichment_etl",
    "run_ga4_articles_etl",
    "run_ga4_events_etl",
    "run_ga4_home_cities_etl",
    "run_ga4_home_regions_etl",
    "run_ga4_site_monthly_etl",
    "run_ga4_videos_daily_etl",
    "run_join_ga4_cms_etl",
]
