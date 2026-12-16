"""Structured pipeline observability, heartbeat JSON, and crash handlers.

Writes atomic JSON run summaries to ``<status_dir>/last_run.json`` and optionally
preserves historical snapshots in ``<status_dir>/runs/<timestamp>.json``.
"""

from __future__ import annotations

import json
import os
import sys
import uuid
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator
from zoneinfo import ZoneInfo

VALID_STATUSES = frozenset({"running", "success", "partial", "empty", "error"})


def resolve_status_dir(default_logs_dir: str | Path | None = None) -> Path:
    explicit = os.getenv("STATUS_DIR", "").strip()
    if explicit:
        return Path(explicit)
    if default_logs_dir:
        return Path(default_logs_dir) / "status"
    for env_name in ("BASE_LOGS", "LOG_DIR"):
        value = os.getenv(env_name, "").strip()
        if value:
            return Path(value) / "status"
    return Path("logs") / "status"


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    with tmp.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    tmp.replace(path)


class StatusReporter:
    """Atomic JSON heartbeat and execution tracker for scheduled data jobs."""

    def __init__(
        self,
        project: str,
        job_name: str,
        *,
        timezone_name: str = "America/Sao_Paulo",
        status_dir: str | Path | None = None,
        default_logs_dir: str | Path | None = None,
        last_run_filename: str | None = None,
        history_enabled: bool | None = None,
    ) -> None:
        self.project = project
        self.job_name = job_name
        self.timezone = timezone_name
        self.run_id = str(uuid.uuid4())
        self.status_dir = (
            Path(status_dir) if status_dir else resolve_status_dir(default_logs_dir)
        )
        self.last_run_path = self.status_dir / (last_run_filename or "last_run.json")
        self.runs_dir = self.status_dir / "runs"

        if history_enabled is None:
            history_enabled = os.getenv("STATUS_HISTORY_ENABLED", "true").strip().lower() in {
                "1",
                "true",
                "yes",
                "on",
            }
        self.history_enabled = history_enabled
        self._started_at: datetime | None = None
        self._finished = False
        self._payload_base: dict[str, Any] = {}
        self.last_payload: dict[str, Any] = {}

    def _now(self) -> datetime:
        return datetime.now(ZoneInfo(self.timezone))

    def start_run(self, **extra: Any) -> None:
        self._started_at = self._now()
        self._finished = False
        self._payload_base = extra
        self._write("running", finished=False, message="Pipeline execution started", **extra)

    def finish(
        self,
        status: str,
        *,
        message: str = "",
        checks: dict[str, Any] | None = None,
        metrics: dict[str, Any] | None = None,
        outputs: dict[str, Any] | None = None,
        errors: list[dict[str, Any]] | None = None,
        steps: list[dict[str, Any]] | None = None,
        **extra: Any,
    ) -> None:
        if status not in VALID_STATUSES - {"running"}:
            raise ValueError(f"Invalid terminal status: {status}")
        self._finished = True
        self._write(
            status,
            finished=True,
            message=message,
            checks=checks or {},
            metrics=metrics or {},
            outputs=outputs or {},
            errors=errors or [],
            steps=steps,
            **extra,
        )

    def _write(
        self,
        status: str,
        *,
        finished: bool,
        message: str,
        checks: dict[str, Any] | None = None,
        metrics: dict[str, Any] | None = None,
        outputs: dict[str, Any] | None = None,
        errors: list[dict[str, Any]] | None = None,
        steps: list[dict[str, Any]] | None = None,
        **extra: Any,
    ) -> None:
        started_at = self._started_at or self._now()
        finished_at = self._now() if finished else None
        duration = (
            round((finished_at - started_at).total_seconds(), 2)
            if finished_at is not None
            else None
        )

        payload: dict[str, Any] = {
            "project": self.project,
            "job_name": self.job_name,
            "run_id": self.run_id,
            "status": status,
            "started_at": started_at.isoformat(timespec="seconds"),
            "finished_at": finished_at.isoformat(timespec="seconds") if finished_at else None,
            "duration_seconds": duration,
            "timezone": self.timezone,
            "message": message,
            "checks": checks or {},
            "metrics": metrics or {},
            "outputs": outputs or {},
            "errors": errors or [],
        }
        if steps is not None:
            payload["steps"] = steps
        payload.update(self._payload_base)
        payload.update(extra)
        self.last_payload = payload

        _atomic_write_json(self.last_run_path, payload)
        if self.history_enabled and finished:
            stamp = started_at.strftime("%Y-%m-%dT%H-%M-%S")
            history_name = f"{stamp}_{self.run_id[:8]}.json"
            if self.last_run_path.name != "last_run.json":
                prefix = self.last_run_path.name.replace(".last_run.json", "")
                history_name = f"{prefix}_{history_name}"
            _atomic_write_json(self.runs_dir / history_name, payload)

    @property
    def finished(self) -> bool:
        return self._finished


def install_crash_handlers(reporter: StatusReporter) -> None:
    """Install sys.exit and sys.excepthook wrappers to guarantee terminal status writes."""
    original_exit = sys.exit
    original_excepthook = sys.excepthook

    def hooked_exit(code: int | str | None = 0) -> None:
        if not reporter.finished:
            numeric = code if isinstance(code, int) else (1 if code else 0)
            if numeric:
                reporter.finish("error", message=f"Process terminated with exit code {numeric}")
            else:
                reporter.finish("success", message="Process terminated cleanly")
        original_exit(code)

    def hooked_excepthook(exc_type: Any, exc_value: Any, exc_tb: Any) -> None:
        if exc_type is SystemExit:
            original_excepthook(exc_type, exc_value, exc_tb)
            return
        if not reporter.finished:
            reporter.finish(
                "error",
                message=str(exc_value),
                errors=[{"type": exc_type.__name__, "message": str(exc_value)}],
            )
        original_excepthook(exc_type, exc_value, exc_tb)

    sys.exit = hooked_exit  # type: ignore[assignment]
    sys.excepthook = hooked_excepthook


@contextmanager
def status_run(project: str, job_name: str, **kwargs: Any) -> Iterator[StatusReporter]:
    reporter = StatusReporter(project, job_name, **kwargs)
    reporter.start_run()
    try:
        yield reporter
    except Exception as exc:
        if not reporter.finished:
            reporter.finish(
                "error",
                message=str(exc),
                errors=[{"type": type(exc).__name__, "message": str(exc)}],
            )
        raise
