"""Centralized, environment-driven configuration for the Editorial Analytics Pipeline.

All infrastructure targets, GA4 property IDs, editorial routing rules, and entity lists
are externalized from code so the same codebase runs identically in production
(SQL Server + GA4 + BERT + OpenAI) and in local/demo mode (SQLite + synthetic data).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - stdlib fallback for zero-dependency demo mode
    def load_dotenv(dotenv_path: str | Path = ".env") -> bool:
        path = Path(dotenv_path)
        if not path.is_file():
            return False
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))
        return True

load_dotenv()


# Default fictional media group configuration (Horizonte Media Group)
DEFAULT_OUTLETS: dict[str, dict[str, str]] = {
    "100000001": {
        "name": "Diário Horizonte",
        "domain": "diariohorizonte.com.br",
        "video_domain": "videos.diariohorizonte.com.br",
        "stories_domain": "stories.diariohorizonte.com.br",
    },
    "100000002": {
        "name": "Correio do Cerrado",
        "domain": "correiodocerrado.com.br",
    },
    "100000003": {
        "name": "Jornal Agora",
        "domain": "agora.diariohorizonte.com.br",
    },
}

DEFAULT_REGIONAL_PATHS: tuple[str, ...] = (
    "/regiao-metropolitana",
    "/regiao-central",
    "/regiao-norte",
    "/regiao-sul",
    "/regiao-leste",
    "/regiao-oeste",
    "/regiao-serrana",
    "/regiao-litoral",
)

# Event name (GA4) -> normalized database column name
EVENT_NAME_TO_COLUMN: dict[str, str] = {
    "article_audio_play": "article_audio_play",
    "article_audio_pause": "article_audio_pause",
    "article_audio_ended": "article_audio_ended",
    "click_subscription": "click_subscription",
    "subscribe_sidebar_cta": "subscribe_sidebar_cta",
    "subscribe-menu-cta": "subscribe_menu_cta",
    "click_whatsapp_header": "click_whatsapp_header",
    "digital-edition-menu": "digital_edition_menu",
    "contact-submit": "contact_submit",
    "share": "share",
    "radio-next": "radio_next",
    "radio-play": "radio_play",
    "radio-prev": "radio_prev",
    "newsletter_submit": "newsletter_submit",
    "user_access_key_used": "user_access_key_used",
    "click-whatsapp-sidebar": "click_whatsapp_sidebar",
    "view_search_results": "view_search_results",
}

# Canonical URL path fragment -> Standardized editorial section
SECTION_PATH_RULES: tuple[tuple[str, str], ...] = (
    ("/cidades/", "Cidades"),
    ("/economia/", "Economia"),
    ("/esporte/", "Esporte"),
    ("/cultura/", "Cultura & Magazine"),
    ("/mundo/", "Mundo"),
    ("/opiniao/", "Opinião"),
    ("/politica/", "Política"),
    ("/tecnologia/", "Tecnologia"),
    ("/emprego/", "Emprego & Carreira"),
    ("/entretenimento/", "Entretenimento"),
    ("/clima/", "Clima"),
    ("/saude/", "Saúde"),
)

# Special editorial column overrides (matched before URL path rules)
COLUMN_OVERRIDES: dict[str, str] = {
    "Coluna Panorama": "Coluna Panorama",
    "Blog Política em Pauta": "Política",
    "Coluna Mercado & Finanças": "Economia",
    "Clima": "Clima",
}

# Internal newsroom brand identities (attributed as internal content, Pertence=0, materia_interna=1)
INTERNAL_BRAND_ENTITIES: frozenset[str] = frozenset(
    {
        "diario horizonte",
        "redacao",
        "redacao diario horizonte",
        "correio do cerrado",
        "jornal agora",
        "radio horizonte",
        "tv horizonte",
        "portal horizonte",
        "grupo horizonte",
    }
)

# External wire agencies & syndication partners (Pertence=0, materia_interna=0)
EXTERNAL_WIRE_ENTITIES: frozenset[str] = frozenset(
    {
        "agencia nacional",
        "wirepress",
        "portal entretenimento",
        "horoscopo vida",
        "agencia global",
    }
)

# Known fictional alias normalizations (raw normalized alias -> canonical name)
AUTHOR_ALIASES: dict[str, str] = {
    "agencia nacional noticias": "agencia nacional",
    "wire press": "wirepress",
    "wirepres": "wirepress",
    "redacao diario horizonte": "diario horizonte",
    "redacao": "diario horizonte",
    "redacao agora": "jornal agora",
    "redacao do agora": "jornal agora",
    "radio horizonte fm": "radio horizonte",
    "camila alencar c alencar": "camila alencar",
    "rafael n": "rafael nogueira",
    "bea monteiro": "beatriz monteiro",
    "dani siqueira": "daniela siqueira",
}

GENERIC_VIDEO_TITLES: frozenset[str] = frozenset(
    {
        "",
        "vídeos",
        "videos",
        "cidades",
        "economia",
        "política",
        "politica",
        "esporte",
        "cultura",
        "mundo",
        "opinião",
        "opiniao",
        "clima",
        "diário horizonte",
        "diario horizonte",
        "horizonte explica",
        "home",
        "(not set)",
    }
)


def _env_list(name: str, default: list[str]) -> list[str]:
    raw = os.getenv(name, "").strip()
    if not raw:
        return list(default)
    return [item.strip() for item in raw.split(",") if item.strip()]


@dataclass(frozen=True)
class DatabaseConfig:
    backend: str = field(default_factory=lambda: os.getenv("DB_BACKEND", "sqlite").strip().lower())
    sqlite_path: Path = field(
        default_factory=lambda: Path(os.getenv("SQLITE_DB_PATH", "data/editorial_analytics.db"))
    )
    sql_server_analytics: str = field(
        default_factory=lambda: os.getenv("SQL_SERVER_ANALYTICS", "sql-analytics.internal.local")
    )
    sql_database_analytics: str = field(
        default_factory=lambda: os.getenv("SQL_DATABASE_ANALYTICS", "DB_EDITORIAL_ANALYTICS")
    )
    sql_server_cms: str = field(
        default_factory=lambda: os.getenv("SQL_SERVER_CMS", "sql-analytics.internal.local")
    )
    sql_database_cms: str = field(
        default_factory=lambda: os.getenv("SQL_DATABASE_CMS", "DW_CMS")
    )
    sql_server_hr: str = field(
        default_factory=lambda: os.getenv("SQL_SERVER_HR", "sql-hr.internal.local")
    )
    sql_database_hr: str = field(
        default_factory=lambda: os.getenv("SQL_DATABASE_HR", "DB_HR_ANALYTICS")
    )
    username: str = field(default_factory=lambda: os.getenv("DB_USERNAME", ""))
    password: str = field(default_factory=lambda: os.getenv("DB_PASSWORD", ""))
    odbc_driver: str = field(
        default_factory=lambda: os.getenv("SQL_ODBC_DRIVER", "ODBC Driver 18 for SQL Server")
    )
    batch_size: int = field(default_factory=lambda: int(os.getenv("DB_BATCH_SIZE", "5000")))
    connect_timeout: int = field(default_factory=lambda: int(os.getenv("DB_TIMEOUT", "60")))


@dataclass(frozen=True)
class GA4Config:
    primary_property_id: str = field(
        default_factory=lambda: os.getenv("GA4_PRIMARY_PROPERTY_ID", "100000001")
    )
    all_property_ids: list[str] = field(
        default_factory=lambda: _env_list(
            "GA4_PROPERTY_IDS", ["100000001", "100000002", "100000003"]
        )
    )
    video_allowed_hostnames: list[str] = field(
        default_factory=lambda: _env_list(
            "GA4_VIDEO_HOSTNAMES",
            ["videos.diariohorizonte.com.br", "diariohorizonte.com.br"],
        )
    )
    video_portal_hostname: str = field(
        default_factory=lambda: os.getenv(
            "GA4_VIDEO_PORTAL_HOSTNAME", "videos.diariohorizonte.com.br"
        )
    )
    brand_title_suffix: str = field(
        default_factory=lambda: os.getenv("BRAND_TITLE_SUFFIX", "Diário Horizonte")
    )
    regional_paths: list[str] = field(
        default_factory=lambda: _env_list("GA4_REGIONAL_PATHS", list(DEFAULT_REGIONAL_PATHS))
    )
    web_stories_fragment: str = field(
        default_factory=lambda: os.getenv("GA4_WEB_STORIES_FRAGMENT", "/web-stories/")
    )
    video_lookback_days: int = field(
        default_factory=lambda: int(os.getenv("GA4_VIDEO_LOOKBACK_DAYS", "3"))
    )
    close_month_lookback_days: int = field(
        default_factory=lambda: int(os.getenv("GA4_CLOSE_MONTH_LOOKBACK_DAYS", "3"))
    )
    page_limit: int = field(default_factory=lambda: int(os.getenv("GA4_PAGE_LIMIT", "10000")))


@dataclass(frozen=True)
class EnrichmentConfig:
    sentiment_backend: str = field(
        default_factory=lambda: os.getenv("SENTIMENT_BACKEND", "lexicon").strip().lower()
    )
    bert_model_name: str = field(
        default_factory=lambda: os.getenv(
            "BERT_MODEL_NAME", "neuralmind/bert-base-portuguese-cased"
        )
    )
    bert_weights_path: str = field(default_factory=lambda: os.getenv("MODEL_PATH", ""))
    bert_batch_size: int = field(default_factory=lambda: int(os.getenv("BERT_BATCH_SIZE", "32")))
    openai_api_key: str = field(default_factory=lambda: os.getenv("OPENAI_API_KEY", ""))
    openai_model: str = field(default_factory=lambda: os.getenv("OPENAI_MODEL", "gpt-4o-mini"))
    fuzzy_threshold: float = field(default_factory=lambda: float(os.getenv("FUZZY_THRESHOLD", "88")))
    fuzzy_margin: float = field(default_factory=lambda: float(os.getenv("FUZZY_MARGIN", "6")))
    fuzzy_first_name_min: float = field(
        default_factory=lambda: float(os.getenv("FUZZY_FIRST_NAME_MIN", "85"))
    )


@dataclass(frozen=True)
class PipelineConfig:
    project_name: str = field(
        default_factory=lambda: os.getenv("PIPELINE_PROJECT", "editorial-analytics-pipeline")
    )
    job_name: str = field(
        default_factory=lambda: os.getenv("PIPELINE_JOB_NAME", "daily-editorial-etl")
    )
    timezone_name: str = field(
        default_factory=lambda: os.getenv("PIPELINE_TIMEZONE", "America/Sao_Paulo")
    )
    log_dir: Path = field(default_factory=lambda: Path(os.getenv("LOG_DIR", "logs")))
    demo_mode: bool = field(
        default_factory=lambda: os.getenv("DEMO_MODE", "false").strip().lower()
        in {"1", "true", "yes", "on"}
    )
    db: DatabaseConfig = field(default_factory=DatabaseConfig)
    ga4: GA4Config = field(default_factory=GA4Config)
    enrichment: EnrichmentConfig = field(default_factory=EnrichmentConfig)

    @property
    def tz(self) -> ZoneInfo:
        return ZoneInfo(self.timezone_name)

    def now(self) -> datetime:
        return datetime.now(self.tz)

    def yesterday(self) -> date:
        return (self.now() - timedelta(days=1)).date()

    @classmethod
    def for_demo(cls, sqlite_path: str | Path = "data/demo_editorial.db") -> "PipelineConfig":
        """Factory returning an isolated, zero-credential configuration for local demo runs."""
        return cls(
            project_name="editorial-analytics-pipeline",
            job_name="editorial-demo-run",
            demo_mode=True,
            log_dir=Path("logs"),
            db=DatabaseConfig(backend="sqlite", sqlite_path=Path(sqlite_path)),
            enrichment=EnrichmentConfig(sentiment_backend="lexicon", openai_api_key=""),
        )
