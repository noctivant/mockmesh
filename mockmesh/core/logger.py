"""
mockmesh.core.logger
~~~~~~~~~~~~~~~~~~~~
Structured JSON logging for MockMesh.

By default ALL output goes ONLY to the rotating JSON file::

    ~/.mockmesh/logs/mockmesh.log   (or <workspace>/logs/mockmesh.log)

Console output is **opt-in** via ``console_log=True``.  This keeps
application stdout clean so MockMesh internal logs never appear there
unless explicitly requested.

File behaviour
--------------
* Always JSON, regardless of ``console_log``.
* Rotating: 5 MB per file, 5 backups kept  →  ≤ 25 MB on disk.
* A single announcement line is printed to stdout when the file is
  first created (so the developer knows the path), then stdout is silent.
"""

from __future__ import annotations

import json
import logging
import logging.handlers
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

_LOGGER_NAME  = "mockmesh"
_MAX_BYTES    = 5 * 1024 * 1024   # 5 MB per file
_BACKUP_COUNT = 5


# ---------------------------------------------------------------------------
# Formatters
# ---------------------------------------------------------------------------

class _JsonFormatter(logging.Formatter):
    """Single-line JSON record."""
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(tz=timezone.utc).isoformat(),
            "level":     record.levelname,
            "logger":    record.name,
            "message":   record.getMessage(),
        }
        for k, v in record.__dict__.items():
            if k.startswith("mm_"):
                payload[k[3:]] = v
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)


class _HumanFormatter(logging.Formatter):
    """Concise human-readable record (used when console_log=True)."""
    def format(self, record: logging.LogRecord) -> str:
        ts     = datetime.now(tz=timezone.utc).strftime("%H:%M:%S")
        extras = {k[3:]: v for k, v in record.__dict__.items() if k.startswith("mm_")}
        line   = f"[{ts}] {record.levelname:<7} {record.name} – {record.getMessage()}"
        if extras:
            line += "  " + " ".join(f"{k}={v}" for k, v in extras.items())
        return line


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def get_logger(name: Optional[str] = None) -> logging.Logger:
    """Return a ``mockmesh[.<name>]`` child logger."""
    return logging.getLogger(f"{_LOGGER_NAME}.{name}" if name else _LOGGER_NAME)


def configure_logging(
    level:       int                    = logging.DEBUG,
    console_log: bool                   = False,
    json_console: bool                  = True,
    log_dir:     Optional[Path | str]   = None,
) -> Path:
    """Bootstrap the MockMesh logger.

    Parameters
    ----------
    level:
        Python logging level (default ``DEBUG``).
    console_log:
        When ``False`` (the default) **no output goes to stdout** — all
        records are written only to the rotating JSON file.
        Set ``True`` to mirror records to the console as well.
    json_console:
        When ``console_log=True``, use JSON format on the console.
        Set ``False`` for human-readable console output.
        Has no effect when ``console_log=False``.
    log_dir:
        Directory that will contain ``mockmesh.log``.
        Defaults to ``~/.mockmesh/logs/``.

    Returns
    -------
    Path
        Absolute path to the log file.

    Note on class hierarchy
    -----------------------
    ``RotatingFileHandler`` IS a ``StreamHandler`` (via ``FileHandler``).
    We use ``type(h) is X`` exact-type checks so that the file handler
    is never mistaken for the console handler.
    """
    root = logging.getLogger(_LOGGER_NAME)
    root.setLevel(level)
    root.propagate = False

    log_path_dir = Path(log_dir) if log_dir else Path.home() / ".mockmesh" / "logs"
    log_file     = log_path_dir / "mockmesh.log"

    existing_types = {type(h) for h in root.handlers}

    # ── Optional console handler ───────────────────────────────────────
    if console_log:
        if logging.StreamHandler not in existing_types:
            ch = logging.StreamHandler(sys.stdout)
            ch.setFormatter(_JsonFormatter() if json_console else _HumanFormatter())
            root.addHandler(ch)
    else:
        # Actively remove any existing StreamHandler so re-initialisation
        # with console_log=False correctly silences the console.
        to_remove = [h for h in root.handlers if type(h) is logging.StreamHandler]
        for h in to_remove:
            root.removeHandler(h)

    # ── Rotating JSON file handler (always) ───────────────────────────
    if logging.handlers.RotatingFileHandler not in existing_types:
        try:
            log_path_dir.mkdir(parents=True, exist_ok=True)
            fh = logging.handlers.RotatingFileHandler(
                filename=str(log_file),
                maxBytes=_MAX_BYTES,
                backupCount=_BACKUP_COUNT,
                encoding="utf-8",
            )
            fh.setFormatter(_JsonFormatter())   # always JSON in the file
            root.addHandler(fh)

            # Log the file path — goes to the file only (never stdout)
            root.info("Log file initialised",
                      extra={"mm_log_file": str(log_file)})

        except OSError as exc:
            # Non-fatal – fall back to console if we cannot create the file
            if not any(type(h) is logging.StreamHandler for h in root.handlers):
                fh_fallback = logging.StreamHandler(sys.stdout)
                fh_fallback.setFormatter(_JsonFormatter())
                root.addHandler(fh_fallback)
            root.warning("Log file could not be created – console fallback",
                         extra={"mm_error": str(exc), "mm_path": str(log_file)})

    return log_file
