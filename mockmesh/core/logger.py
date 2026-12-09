from __future__ import annotations

import json
import logging
import logging.handlers
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

_LOGGER_NAME = "mockmesh"
_MAX_BYTES = 5 * 1024 * 1024
_BACKUP_COUNT = 5


class _JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for k, v in record.__dict__.items():
            if k.startswith("mm_"):
                payload[k[3:]] = v
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


class _HumanFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.now(tz=timezone.utc).strftime("%H:%M:%S")
        extras = {k[3:]: v for k, v in record.__dict__.items() if k.startswith("mm_")}
        line = f"[{ts}] {record.levelname:<7} {record.name} – {record.getMessage()}"
        if extras:
            line += "  " + " ".join(f"{k}={v}" for k, v in extras.items())
        return line


class _ConsoleHandler(logging.StreamHandler):
    """Marker subclass so console handlers can be found without touching user handlers."""


def get_logger(name: Optional[str] = None) -> logging.Logger:
    return logging.getLogger(f"{_LOGGER_NAME}.{name}" if name else _LOGGER_NAME)


def configure_logging(
    level: int = logging.INFO,
    console_log: bool = False,
    json_console: bool = True,
    log_dir: Optional[Path | str] = None,
) -> Path:
    """Configure the ``mockmesh`` logger.

    Logs always go to ``<log_dir>/mockmesh.log`` (rotating, JSON lines).
    Calling this again with a different ``log_dir`` moves the file handler.
    """
    root = logging.getLogger(_LOGGER_NAME)
    root.setLevel(level)
    root.propagate = False

    log_file = (Path(log_dir) if log_dir else Path.home() / ".mockmesh" / "logs") / "mockmesh.log"

    for h in [h for h in root.handlers if isinstance(h, _ConsoleHandler)]:
        root.removeHandler(h)
    if console_log:
        ch = _ConsoleHandler(sys.stdout)
        ch.setFormatter(_JsonFormatter() if json_console else _HumanFormatter())
        root.addHandler(ch)

    current = [h for h in root.handlers if isinstance(h, logging.handlers.RotatingFileHandler)]
    if any(h.baseFilename == os.path.abspath(log_file) for h in current):
        return log_file
    for h in current:
        root.removeHandler(h)
        h.close()

    try:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        fh = logging.handlers.RotatingFileHandler(
            filename=str(log_file), maxBytes=_MAX_BYTES,
            backupCount=_BACKUP_COUNT, encoding="utf-8",
        )
        fh.setFormatter(_JsonFormatter())
        root.addHandler(fh)
        root.debug("Log file initialised", extra={"mm_log_file": str(log_file)})
    except OSError as exc:
        if not console_log:
            fallback = _ConsoleHandler(sys.stderr)
            fallback.setFormatter(_HumanFormatter())
            root.addHandler(fallback)
        root.warning("Log file could not be created – logging to console",
                     extra={"mm_error": str(exc), "mm_path": str(log_file)})
    return log_file


def close_file_logging(log_dir: Path | str) -> None:
    """Detach the file handler writing into ``log_dir`` (used before deleting a temp workspace)."""
    target = os.path.abspath(Path(log_dir) / "mockmesh.log")
    root = logging.getLogger(_LOGGER_NAME)
    for h in list(root.handlers):
        if isinstance(h, logging.handlers.RotatingFileHandler) and h.baseFilename == target:
            root.removeHandler(h)
            h.close()
