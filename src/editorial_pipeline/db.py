"""Unified database abstraction supporting SQL Server (production) and SQLite (local/demo).

Centralizes connection retries, transactional idempotent loads (DELETE + bulk INSERT
and UPSERT/MERGE), SARGable date-range filters, and temp-table filtered joins.
Uses pure standard library types so demo/local execution requires zero third-party packages,
while production mode leverages pyodbc + fast_executemany.
"""

from __future__ import annotations

import logging
import math
import sqlite3
import time
from contextlib import contextmanager
from datetime import date, datetime
from typing import Any, Iterator, Mapping, Sequence

from editorial_pipeline.config import DatabaseConfig, EVENT_NAME_TO_COLUMN

logger = logging.getLogger(__name__)


def to_db_value(val: Any) -> Any:
    """Normalize scalar values into native Python types safe for pyodbc and sqlite3."""
    if val is None:
        return None
    if isinstance(val, float) and math.isnan(val):
        return None
    if hasattr(val, "to_pydatetime"):
        return val.to_pydatetime().replace(microsecond=0)
    if hasattr(val, "item") and callable(val.item):
        return val.item()
    return val


def to_sqlite_value(val: Any) -> Any:
    """Serialize dates, timestamps, and booleans cleanly for SQLite."""
    val = to_db_value(val)
    if isinstance(val, datetime):
        return val.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(val, date):
        return val.strftime("%Y-%m-%d")
    if isinstance(val, bool):
        return int(val)
    return val


def _build_sqlite_schema() -> str:
    event_cols = ",\n            ".join(
        f"{col} INTEGER NOT NULL DEFAULT 0" for col in EVENT_NAME_TO_COLUMN.values()
    )
    return f"""
        CREATE TABLE IF NOT EXISTS raw_ga4_daily (
            id TEXT NOT NULL,
            page_path TEXT NOT NULL,
            screen_page_views INTEGER NOT NULL,
            user_engagement_duration INTEGER NOT NULL,
            total_users INTEGER NOT NULL,
            scrolled_users INTEGER NOT NULL,
            active_users INTEGER NOT NULL,
            sessions INTEGER NOT NULL,
            engaged_sessions INTEGER NOT NULL,
            start_date_ga4 TEXT NOT NULL,
            end_date_ga4 TEXT NOT NULL,
            PRIMARY KEY (id, start_date_ga4)
        );
        CREATE INDEX IF NOT EXISTS idx_raw_ga4_daily_date ON raw_ga4_daily (start_date_ga4);

        CREATE TABLE IF NOT EXISTS home_ga4_cities (
            city TEXT NOT NULL,
            region TEXT NOT NULL,
            start_date_ga4 TEXT NOT NULL,
            end_date_ga4 TEXT NOT NULL,
            property_id TEXT NOT NULL,
            screen_page_views INTEGER NOT NULL,
            sessions INTEGER NOT NULL,
            total_users INTEGER NOT NULL,
            PRIMARY KEY (property_id, start_date_ga4, city, region)
        );
        CREATE INDEX IF NOT EXISTS idx_home_cities_date ON home_ga4_cities (start_date_ga4, property_id);

        CREATE TABLE IF NOT EXISTS home_ga4_regions (
            city TEXT NOT NULL,
            region TEXT NOT NULL,
            start_date_ga4 TEXT NOT NULL,
            end_date_ga4 TEXT NOT NULL,
            property_id TEXT NOT NULL,
            unified_page_path TEXT NOT NULL,
            screen_page_views INTEGER NOT NULL,
            sessions INTEGER NOT NULL,
            total_users INTEGER NOT NULL,
            PRIMARY KEY (property_id, start_date_ga4, unified_page_path, city, region)
        );
        CREATE INDEX IF NOT EXISTS idx_home_regions_date ON home_ga4_regions (start_date_ga4, property_id);

        CREATE TABLE IF NOT EXISTS processed_cms_daily (
            id TEXT NOT NULL,
            section_raw TEXT NOT NULL,
            title TEXT NOT NULL,
            published_at TEXT NOT NULL,
            author TEXT NOT NULL,
            url_path TEXT NOT NULL,
            section_standardized TEXT NOT NULL,
            is_staff_match INTEGER NOT NULL,
            similarity_score REAL NOT NULL,
            matched_hr_name TEXT NOT NULL,
            is_internal_content INTEGER NOT NULL,
            author_count INTEGER NOT NULL,
            predicted_sentiment TEXT NOT NULL,
            PRIMARY KEY (id, author)
        );
        CREATE INDEX IF NOT EXISTS idx_cms_published ON processed_cms_daily (published_at);

        CREATE TABLE IF NOT EXISTS processed_ga4_cms_daily (
            id TEXT NOT NULL,
            page_path TEXT NOT NULL,
            screen_page_views INTEGER NOT NULL,
            user_engagement_duration INTEGER NOT NULL,
            total_users INTEGER NOT NULL,
            scrolled_users INTEGER NOT NULL,
            active_users INTEGER NOT NULL,
            sessions INTEGER NOT NULL,
            engaged_sessions INTEGER NOT NULL,
            start_date_ga4 TEXT NOT NULL,
            end_date_ga4 TEXT NOT NULL,
            section_raw TEXT NOT NULL,
            title TEXT NOT NULL,
            published_at TEXT NOT NULL,
            author TEXT NOT NULL,
            url_path TEXT NOT NULL,
            section_standardized TEXT NOT NULL,
            is_staff_match INTEGER NOT NULL,
            similarity_score REAL NOT NULL,
            matched_hr_name TEXT NOT NULL,
            is_internal_content INTEGER NOT NULL,
            author_count INTEGER NOT NULL,
            predicted_sentiment TEXT NOT NULL,
            PRIMARY KEY (id, start_date_ga4, author)
        );
        CREATE INDEX IF NOT EXISTS idx_ga4_cms_date ON processed_ga4_cms_daily (start_date_ga4);

        CREATE TABLE IF NOT EXISTS ga4_events_daily (
            id TEXT NOT NULL,
            page_title TEXT NOT NULL,
            start_date_ga4 TEXT NOT NULL,
            end_date_ga4 TEXT NOT NULL,
            {event_cols},
            PRIMARY KEY (id, start_date_ga4)
        );
        CREATE INDEX IF NOT EXISTS idx_ga4_events_date ON ga4_events_daily (start_date_ga4);

        CREATE TABLE IF NOT EXISTS ga4_site_monthly (
            property_id TEXT NOT NULL,
            year_month TEXT NOT NULL,
            month_ref_date TEXT NOT NULL,
            collection_start_date TEXT NOT NULL,
            collection_end_date TEXT NOT NULL,
            is_month_closed INTEGER NOT NULL,
            page_view INTEGER NOT NULL,
            screen_view INTEGER NOT NULL,
            video_play INTEGER NOT NULL,
            page_view_web_stories INTEGER NOT NULL,
            total_views INTEGER NOT NULL,
            sessions INTEGER NOT NULL,
            total_users INTEGER NOT NULL,
            active_users INTEGER NOT NULL,
            new_users INTEGER NOT NULL,
            total_engagement_sec INTEGER NOT NULL,
            avg_engagement_active_user_sec REAL NOT NULL,
            avg_session_duration_sec REAL NOT NULL,
            pageviews_per_user REAL NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (property_id, year_month)
        );

        CREATE TABLE IF NOT EXISTS ga4_videos_daily (
            property_id TEXT NOT NULL,
            ga4_date TEXT NOT NULL,
            host_name TEXT NOT NULL,
            video_id TEXT NOT NULL,
            platform_origin TEXT NOT NULL,
            video_slug TEXT NOT NULL,
            video_url TEXT NOT NULL,
            video_title TEXT NOT NULL,
            video_play_total INTEGER NOT NULL,
            video_play_embed INTEGER NOT NULL,
            video_play_direct INTEGER NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (property_id, ga4_date, host_name, video_id)
        );
        CREATE INDEX IF NOT EXISTS idx_videos_date ON ga4_videos_daily (ga4_date, property_id);
    """


class WarehouseDB:
    """Database adapter encapsulating SQLite (local/demo) and SQL Server (production)."""

    def __init__(self, config: DatabaseConfig) -> None:
        self.config = config
        self.backend = config.backend
        if self.backend not in {"sqlite", "sqlserver"}:
            raise ValueError(f"Unsupported DB_BACKEND: {self.backend}")
        if self.backend == "sqlite":
            self.config.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
            self.init_sqlite_schema()

    def init_sqlite_schema(self) -> None:
        with self.connect() as conn:
            conn.executescript(_build_sqlite_schema())
            conn.commit()

    def _connect_sqlserver(self, server: str, database: str, max_attempts: int = 5) -> Any:
        import pyodbc  # Lazy import so demo mode needs zero ODBC drivers

        conn_str = (
            f"DRIVER={{{self.config.odbc_driver}}};"
            f"Server={server.strip()};"
            f"Database={database.strip()};"
            f"UID={self.config.username};"
            f"PWD={self.config.password};"
            "Encrypt=yes;"
            "TrustServerCertificate=yes;"
            "MultiSubnetFailover=Yes;"
            f"Connection Timeout={self.config.connect_timeout};"
        )
        for attempt in range(1, max_attempts + 1):
            try:
                logger.info(
                    "Connecting to SQL Server %s/%s (attempt %d/%d)...",
                    server,
                    database,
                    attempt,
                    max_attempts,
                )
                return pyodbc.connect(conn_str, timeout=self.config.connect_timeout)
            except pyodbc.Error as exc:
                logger.warning("SQL Server connection failed: %s", exc)
                if attempt == max_attempts:
                    raise
                time.sleep(min(2**attempt, 30))
        raise RuntimeError("Unreachable")

    @contextmanager
    def connect(
        self,
        *,
        server: str | None = None,
        database: str | None = None,
    ) -> Iterator[Any]:
        if self.backend == "sqlite":
            conn = sqlite3.connect(str(self.config.sqlite_path), timeout=30.0)
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.row_factory = sqlite3.Row
            try:
                yield conn
            finally:
                conn.close()
        else:
            srv = server or self.config.sql_server_analytics
            db = database or self.config.sql_database_analytics
            conn = self._connect_sqlserver(srv, db)
            try:
                yield conn
            finally:
                conn.close()

    def _escape_col(self, col: str) -> str:
        return f'"{col}"' if self.backend == "sqlite" else f"[{col}]"

    def _prepare_rows(
        self, columns: Sequence[str], records: Sequence[Mapping[str, Any]]
    ) -> list[tuple[Any, ...]]:
        converter = to_sqlite_value if self.backend == "sqlite" else to_db_value
        return [tuple(converter(rec.get(col)) for col in columns) for rec in records]

    def query_dicts(
        self,
        query: str,
        params: Sequence[Any] | None = None,
        *,
        server: str | None = None,
        database: str | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a parameterized SELECT and return rows as dictionaries."""
        with self.connect(server=server, database=database) as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(query, list(params) if params else [])
                col_names = [desc[0] for desc in cursor.description] if cursor.description else []
                rows = cursor.fetchall()
                if self.backend == "sqlite":
                    return [dict(r) for r in rows]
                return [dict(zip(col_names, r)) for r in rows]
            finally:
                cursor.close()

    def replace_partition(
        self,
        table_name: str,
        columns: Sequence[str],
        records: Sequence[Mapping[str, Any]],
        delete_sql: str,
        delete_params: Sequence[Any],
    ) -> int:
        """Atomically DELETE target slice and bulk INSERT replacement rows in one transaction."""
        cols_sql = ", ".join(self._escape_col(c) for c in columns)
        placeholders = ", ".join("?" for _ in columns)
        insert_sql = f"INSERT INTO {table_name} ({cols_sql}) VALUES ({placeholders})"
        rows = self._prepare_rows(columns, records)

        with self.connect() as conn:
            cursor = conn.cursor()
            if self.backend == "sqlserver":
                cursor.fast_executemany = True
            try:
                cursor.execute(delete_sql, list(delete_params))
                batch_size = self.config.batch_size
                for start in range(0, len(rows), batch_size):
                    cursor.executemany(insert_sql, rows[start : start + batch_size])
                conn.commit()
                logger.info("Committed %d row(s) into %s.", len(rows), table_name)
                return len(rows)
            except Exception:
                conn.rollback()
                logger.exception("Transaction failed on %s; rollback executed.", table_name)
                raise
            finally:
                cursor.close()

    def replace_by_ids(
        self,
        table_name: str,
        id_column: str,
        unique_ids: Sequence[str],
        columns: Sequence[str],
        records: Sequence[Mapping[str, Any]],
        chunk_size: int = 500,
    ) -> int:
        """Atomically DELETE only reprocessed IDs (in chunks) and bulk INSERT."""
        cols_sql = ", ".join(self._escape_col(c) for c in columns)
        placeholders = ", ".join("?" for _ in columns)
        insert_sql = f"INSERT INTO {table_name} ({cols_sql}) VALUES ({placeholders})"
        rows = self._prepare_rows(columns, records)

        with self.connect() as conn:
            cursor = conn.cursor()
            if self.backend == "sqlserver":
                cursor.fast_executemany = True
            try:
                for i in range(0, len(unique_ids), chunk_size):
                    id_chunk = list(unique_ids[i : i + chunk_size])
                    ph = ", ".join("?" for _ in id_chunk)
                    cursor.execute(
                        f"DELETE FROM {table_name} WHERE {self._escape_col(id_column)} IN ({ph})",
                        id_chunk,
                    )
                batch_size = self.config.batch_size
                for start in range(0, len(rows), batch_size):
                    cursor.executemany(insert_sql, rows[start : start + batch_size])
                conn.commit()
                logger.info(
                    "Committed %d row(s) into %s across %d unique ID(s).",
                    len(rows),
                    table_name,
                    len(unique_ids),
                )
                return len(rows)
            except Exception:
                conn.rollback()
                logger.exception("ID-chunked load failed on %s; rollback executed.", table_name)
                raise
            finally:
                cursor.close()

    def fetch_cms_for_ids(self, table_name: str, unique_ids: Sequence[str]) -> list[dict[str, Any]]:
        """Filtered JOIN via session-scoped temporary table to avoid full-table scans."""
        if not unique_ids:
            return []

        with self.connect() as conn:
            cursor = conn.cursor()
            try:
                if self.backend == "sqlserver":
                    cursor.fast_executemany = True
                    cursor.execute(
                        "IF OBJECT_ID('tempdb..#ids_ga4') IS NOT NULL DROP TABLE #ids_ga4; "
                        "CREATE TABLE #ids_ga4 (id VARCHAR(100) COLLATE DATABASE_DEFAULT NOT NULL PRIMARY KEY);"
                    )
                    temp_name = "#ids_ga4"
                else:
                    cursor.execute("DROP TABLE IF EXISTS temp_ids_ga4;")
                    cursor.execute("CREATE TEMP TABLE temp_ids_ga4 (id TEXT NOT NULL PRIMARY KEY);")
                    temp_name = "temp_ids_ga4"

                id_tuples = [(uid,) for uid in unique_ids]
                for start in range(0, len(id_tuples), self.config.batch_size):
                    cursor.executemany(
                        f"INSERT INTO {temp_name} (id) VALUES (?)",
                        id_tuples[start : start + self.config.batch_size],
                    )

                cursor.execute(
                    f"SELECT c.* FROM {table_name} c INNER JOIN {temp_name} t ON c.id = t.id"
                )
                col_names = [desc[0] for desc in cursor.description] if cursor.description else []
                rows = cursor.fetchall()
                cursor.execute(f"DROP TABLE {temp_name};")
                if self.backend == "sqlite":
                    return [dict(r) for r in rows]
                return [dict(zip(col_names, r)) for r in rows]
            finally:
                cursor.close()

    def upsert_monthly_kpis(self, table_name: str, records: Sequence[Mapping[str, Any]]) -> int:
        """Idempotent UPSERT (SQL Server MERGE / SQLite ON CONFLICT DO UPDATE)."""
        if not records:
            return 0

        columns = [
            "property_id",
            "year_month",
            "month_ref_date",
            "collection_start_date",
            "collection_end_date",
            "is_month_closed",
            "page_view",
            "screen_view",
            "video_play",
            "page_view_web_stories",
            "total_views",
            "sessions",
            "total_users",
            "active_users",
            "new_users",
            "total_engagement_sec",
            "avg_engagement_active_user_sec",
            "avg_session_duration_sec",
            "pageviews_per_user",
            "updated_at",
        ]
        non_pk_cols = [c for c in columns if c not in {"property_id", "year_month"}]
        converter = to_sqlite_value if self.backend == "sqlite" else to_db_value

        with self.connect() as conn:
            cursor = conn.cursor()
            try:
                cols_sql = ", ".join(columns)
                ph = ", ".join("?" for _ in columns)
                if self.backend == "sqlite":
                    updates = ", ".join(f"{c} = excluded.{c}" for c in non_pk_cols)
                    sql = (
                        f"INSERT INTO {table_name} ({cols_sql}) VALUES ({ph}) "
                        f"ON CONFLICT(property_id, year_month) DO UPDATE SET {updates};"
                    )
                else:
                    updates = ", ".join(f"tgt.{c} = src.{c}" for c in non_pk_cols)
                    src_vals = ", ".join(f"src.{c}" for c in columns)
                    sql = f"""
                        MERGE {table_name} AS tgt
                        USING (VALUES ({ph})) AS src ({cols_sql})
                        ON tgt.property_id = src.property_id AND tgt.year_month = src.year_month
                        WHEN MATCHED THEN UPDATE SET {updates}
                        WHEN NOT MATCHED THEN INSERT ({cols_sql}) VALUES ({src_vals});
                    """

                for rec in records:
                    params = tuple(converter(rec[c]) for c in columns)
                    cursor.execute(sql, params)
                conn.commit()
                logger.info("Upserted %d monthly KPI record(s) into %s.", len(records), table_name)
                return len(records)
            except Exception:
                conn.rollback()
                logger.exception("UPSERT failed on %s; rollback executed.", table_name)
                raise
            finally:
                cursor.close()
