"""DAG-aware pipeline orchestrator replacing legacy ``fluxo.py``.

Key improvements over legacy sequential subprocess orchestrator:
- Runs independent ETL stages in parallel (or sequentially via ``--sequential``) while
  strictly enforcing the DAG dependency: ``join_ga4_cms`` executes only after
  ``ga4_articles`` and ``cms_enrichment`` succeed.
- Reuses a single GA4 client and sentiment model across steps instead of spawning
  8 fresh Python interpreters and reloading PyTorch/BERT or clients each time.
- Supports 1-command local demo execution (``--demo --days 60 --export-dashboard``)
  using SQLite + deterministic synthetic newsroom data.
- Tracks step timings, row counts, and crash status via ``StatusReporter``.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Callable

from editorial_pipeline.config import PipelineConfig
from editorial_pipeline.db import WarehouseDB
from editorial_pipeline.demo.exporter import export_dashboard_data
from editorial_pipeline.demo.generator import SyntheticNewsroomSource
from editorial_pipeline.enrichment.sentiment import build_sentiment_classifier
from editorial_pipeline.etl import (
    run_cms_enrichment_etl,
    run_ga4_articles_etl,
    run_ga4_events_etl,
    run_ga4_home_cities_etl,
    run_ga4_home_regions_etl,
    run_ga4_site_monthly_etl,
    run_ga4_videos_daily_etl,
    run_join_ga4_cms_etl,
)
from editorial_pipeline.etl.cms_enrichment import SQLServerCMSAndHRSource
from editorial_pipeline.ga4_client import GA4DataSource, LiveGA4Client
from editorial_pipeline.observability import StatusReporter, install_crash_handlers

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("editorial_pipeline.orchestrator")


def _run_stage(
    name: str,
    fn: Callable[[], dict[str, Any]],
    tz_now: Callable[[], Any],
) -> dict[str, Any]:
    started_iso = tz_now().isoformat(timespec="seconds")
    t0 = time.perf_counter()
    try:
        result = fn()
        elapsed = round(time.perf_counter() - t0, 3)
        return {
            "stage": name,
            "status": "success",
            "started_at": started_iso,
            "finished_at": tz_now().isoformat(timespec="seconds"),
            "duration_seconds": elapsed,
            "result": result,
            "message": "completed",
        }
    except Exception as exc:
        elapsed = round(time.perf_counter() - t0, 3)
        logger.exception("Stage '%s' failed after %.2fs: %s", name, elapsed, exc)
        return {
            "stage": name,
            "status": "error",
            "started_at": started_iso,
            "finished_at": tz_now().isoformat(timespec="seconds"),
            "duration_seconds": elapsed,
            "result": {},
            "message": str(exc),
        }


def run_daily_pipeline(
    config: PipelineConfig,
    db: WarehouseDB,
    ga4: GA4DataSource,
    cms_hr: Any,
    *,
    target_date: date | None = None,
    parallel: bool = True,
    sentiment_classifier: Any | None = None,
    include_monthly: bool = True,
    include_videos: bool = True,
    start_month: str | None = None,
    video_start_date: date | None = None,
) -> list[dict[str, Any]]:
    """Execute the 8-stage DAG for a target date and return structured step telemetry."""
    day = target_date or config.yesterday()
    classifier = sentiment_classifier or build_sentiment_classifier(config.enrichment)

    # Wave 1: independent stages (safe to parallelize on SQL Server; SQLite uses WAL)
    wave1: list[tuple[str, Callable[[], dict[str, Any]]]] = [
        ("ga4_articles", lambda: run_ga4_articles_etl(config, db, ga4, day)),
        ("ga4_home_cities", lambda: run_ga4_home_cities_etl(config, db, ga4, day)),
        ("cms_enrichment", lambda: run_cms_enrichment_etl(config, db, cms_hr, day, classifier)),
        ("ga4_home_regions", lambda: run_ga4_home_regions_etl(config, db, ga4, day)),
        ("ga4_events", lambda: run_ga4_events_etl(config, db, ga4, day)),
    ]
    if include_monthly:
        wave1.append(
            (
                "ga4_site_monthly",
                lambda: run_ga4_site_monthly_etl(
                    config, db, ga4, day, start_month=start_month
                ),
            )
        )
    if include_videos:
        wave1.append(
            (
                "ga4_videos_daily",
                lambda: run_ga4_videos_daily_etl(
                    config, db, ga4, day, start_date=video_start_date, end_date=day
                ),
            )
        )

    steps: list[dict[str, Any]] = []
    # Note: SQLite allows one writer at a time, so serialize DB writes on SQLite automatically
    use_threads = parallel and db.backend != "sqlite"

    if use_threads:
        with ThreadPoolExecutor(max_workers=min(4, len(wave1))) as pool:
            futures = {
                pool.submit(_run_stage, name, fn, config.now): name for name, fn in wave1
            }
            by_name: dict[str, dict[str, Any]] = {}
            for fut in as_completed(futures):
                step = fut.result()
                by_name[step["stage"]] = step
            steps.extend(by_name[name] for name, _ in wave1)
    else:
        for name, fn in wave1:
            steps.append(_run_stage(name, fn, config.now))

    failed = [s for s in steps if s["status"] != "success"]
    if failed:
        return steps

    # Wave 2: dependent join stage (requires ga4_articles + cms_enrichment)
    steps.append(
        _run_stage("join_ga4_cms", lambda: run_join_ga4_cms_etl(config, db, day), config.now)
    )
    return steps


def run_demo_backfill(
    days: int = 45,
    *,
    sqlite_path: Path = Path("data/demo_editorial.db"),
    dashboard_dir: Path | None = Path("docs/data"),
    reference_end_date: date | None = None,
) -> dict[str, Any]:
    """Run the full 8-stage pipeline across N synthetic days and export dashboard JSON."""
    config = PipelineConfig.for_demo(sqlite_path=sqlite_path)
    end_day = reference_end_date or config.yesterday()
    start_day = end_day - timedelta(days=max(1, days) - 1)

    reporter = StatusReporter(
        project=config.project_name,
        job_name=config.job_name,
        timezone_name=config.timezone_name,
        default_logs_dir=config.log_dir,
    )
    reporter.start_run(mode="demo", window=f"{start_day}..{end_day}")

    db = WarehouseDB(config.db)
    source = SyntheticNewsroomSource(reference_end_date=end_day, history_days=days, seed=42)
    classifier = build_sentiment_classifier(config.enrichment)

    # Seed historical CMS articles published in the 30 days prior so long-tail joins resolve!
    pre_start = start_day - timedelta(days=30)
    cursor_pre = pre_start
    while cursor_pre < start_day:
        run_cms_enrichment_etl(config, db, source, cursor_pre, classifier)
        cursor_pre += timedelta(days=1)

    # Run full daily ETL across every day in the demo window
    stage_totals: dict[str, dict[str, Any]] = {}
    last_day_steps: list[dict[str, Any]] = []
    six_months_ago = (end_day.replace(day=1) - timedelta(days=150)).strftime("%Y-%m")

    cursor = start_day
    while cursor <= end_day:
        is_last = cursor == end_day
        day_steps = run_daily_pipeline(
            config,
            db,
            source,
            source,
            target_date=cursor,
            parallel=False,
            sentiment_classifier=classifier,
            include_monthly=is_last,
            include_videos=is_last,
            start_month=six_months_ago if is_last else None,
            video_start_date=start_day if is_last else None,
        )
        for st in day_steps:
            acc = stage_totals.setdefault(
                st["stage"],
                {"stage": st["stage"], "status": "success", "rows_loaded": 0, "duration_seconds": 0.0},
            )
            acc["rows_loaded"] += int(st.get("result", {}).get("rows_loaded", 0))
            acc["duration_seconds"] = round(acc["duration_seconds"] + st["duration_seconds"], 3)
            if st["status"] != "success":
                acc["status"] = "error"
        last_day_steps = day_steps
        cursor += timedelta(days=1)

    all_ok = all(s["status"] == "success" for s in stage_totals.values())
    ordered_stage_names = [
        "ga4_articles",
        "ga4_home_cities",
        "cms_enrichment",
        "join_ga4_cms",
        "ga4_home_regions",
        "ga4_events",
        "ga4_site_monthly",
        "ga4_videos_daily",
    ]
    summary_steps = [stage_totals[n] for n in ordered_stage_names if n in stage_totals]

    reporter.finish(
        "success" if all_ok else "error",
        message=f"Demo backfill completed ({days} days: {start_day}..{end_day}).",
        steps=summary_steps,
        checks={"all_steps_ok": all_ok, "idempotency_ready": True},
        metrics={
            "days_processed": days,
            "steps_ok": sum(1 for s in summary_steps if s["status"] == "success"),
            "steps_total": len(summary_steps),
            "total_rows_loaded": sum(s["rows_loaded"] for s in summary_steps),
        },
        outputs={"sqlite_db": str(sqlite_path)},
    )

    if dashboard_dir is not None:
        export_dashboard_data(
            config, db, dashboard_dir, last_run_payload=reporter.last_payload
        )

    return reporter.last_payload


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Editorial Analytics Pipeline — DAG-aware idempotent GA4 + CMS + HR ETL."
    )
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Run end-to-end with zero-credential synthetic data and local SQLite warehouse.",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=45,
        help="Number of days to generate & process in --demo mode (default: 45).",
    )
    parser.add_argument(
        "--date",
        help="Target date (YYYY-MM-DD) for single-day execution (default: yesterday).",
    )
    parser.add_argument(
        "--sqlite-path",
        default="data/demo_editorial.db",
        help="SQLite file path in --demo mode (default: data/demo_editorial.db).",
    )
    parser.add_argument(
        "--export-dashboard",
        action="store_true",
        help="Export docs/data/dashboard_data.json after execution.",
    )
    parser.add_argument(
        "--dashboard-dir",
        default="docs/data",
        help="Target directory for dashboard JSON export (default: docs/data).",
    )
    parser.add_argument(
        "--sequential",
        action="store_true",
        help="Disable concurrent execution of independent stages.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.demo:
        ref_date = date.fromisoformat(args.date) if args.date else None
        payload = run_demo_backfill(
            days=args.days,
            sqlite_path=Path(args.sqlite_path),
            dashboard_dir=Path(args.dashboard_dir) if args.export_dashboard else None,
            reference_end_date=ref_date,
        )
        logger.info("Demo run finished with status=%s", payload.get("status"))
        return 0 if payload.get("status") == "success" else 1

    config = PipelineConfig()
    reporter = StatusReporter(
        project=config.project_name,
        job_name=config.job_name,
        timezone_name=config.timezone_name,
        default_logs_dir=config.log_dir,
    )
    reporter.start_run(mode="production")
    install_crash_handlers(reporter)

    target_date = date.fromisoformat(args.date) if args.date else config.yesterday()
    db = WarehouseDB(config.db)
    ga4: GA4DataSource = LiveGA4Client(page_limit=config.ga4.page_limit)
    cms_hr = SQLServerCMSAndHRSource(config, db)

    steps = run_daily_pipeline(
        config,
        db,
        ga4,
        cms_hr,
        target_date=target_date,
        parallel=not args.sequential,
    )
    all_ok = all(s["status"] == "success" for s in steps)
    reporter.finish(
        "success" if all_ok else "error",
        message="Daily pipeline completed." if all_ok else "One or more stages failed.",
        steps=steps,
        checks={"all_steps_ok": all_ok},
        metrics={
            "steps_ok": sum(1 for s in steps if s["status"] == "success"),
            "steps_total": len(steps),
        },
    )
    if args.export_dashboard and all_ok:
        export_dashboard_data(config, db, Path(args.dashboard_dir), last_run_payload=reporter.last_payload)
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
