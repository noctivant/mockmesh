"""
MockMesh
========
Intercept external service calls locally – no ``if ENV == local`` needed.

Quick start::

    import mockmesh
    mockmesh.initialize()

    # opt-in console output:
    mockmesh.initialize(console_log=True)

    # custom response overrides folder:
    mockmesh.initialize(responses_path="config/overrides/")

    mockmesh.shutdown()

Context manager::

    with mockmesh.engine(config_path="mocks.json") as mm:
        run_my_application()
        mm.storage.s3_put("bucket", "key", b"data")
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional

from mockmesh.config.loader import ConfigLoader
from mockmesh.config.resolver import ConfigResolver, Resolution, ResolutionTier
from mockmesh.core.engine import MockMeshEngine
from mockmesh.core.registry import PluginRegistry
from mockmesh.plugins.base import BasePlugin
from mockmesh.response.engine import MockResponse, ResponseEngine
from mockmesh.storage.manager import StorageManager

__version__ = "1.0.0"
__all__ = [
    "initialize", "shutdown", "engine", "register_plugin",
    "MockMeshEngine", "BasePlugin", "MockResponse", "ResponseEngine",
    "StorageManager", "ConfigResolver", "Resolution", "ResolutionTier",
    "__version__",
]

_active_engine: Optional[MockMeshEngine] = None


def initialize(
    config_path:    Optional[str | Path] = None,
    storage_path:   Optional[str | Path] = None,
    log_level:      int  = logging.DEBUG,
    console_log:    bool = False,
    json_console:   bool = True,
    plugins:        Optional[list] = None,
    responses_path: Optional[str | Path] = None,
    use_json_log:   Optional[bool] = None,
) -> MockMeshEngine:
    """Start MockMesh and return the running engine.

    Parameters
    ----------
    config_path:
        Path to a unified JSON override file containing HTTP, AWS, Kafka and
        RabbitMQ routing rules (``{"http": {"rules": [...]}, ...}``).
    storage_path:
        Root directory for the ``.mockmesh/`` workspace (logs, db, blobs).
        Defaults to ``<cwd>/.mockmesh``.
    log_level:
        Python logging level.  Default ``logging.DEBUG``.
    console_log:
        Mirror log records to stdout when ``True``.
        Default ``False`` — file-only logging.
    json_console:
        JSON format on stdout when ``console_log=True`` (default ``True``).
        Set ``False`` for human-readable output.
    plugins:
        Explicit plugin list; ``None`` loads all built-ins.
    responses_path:
        Folder containing per-service JSON override files named exactly like
        the built-in defaults (``aws.json``, ``azure.json``, ``http.json``,
        ``kafka.json``, ``rabbitmq.json``).  Only the files present in this
        folder are applied; absent files fall through to built-in defaults.

        Resolution priority (first wins):

        1. ``responses_path`` — explicit folder passed here
        2. ``.mockmesh/`` in the current working directory — auto-detected if it
           exists and contains at least one ``.json`` file
        3. Built-in ``mockmesh/defaults/`` — always the final fallback
    """
    global _active_engine  # noqa: PLW0603
    if _active_engine is not None:
        return _active_engine
    if use_json_log is not None:
        console_log  = True
        json_console = use_json_log
    _active_engine = MockMeshEngine(
        config_path=config_path,
        storage_path=storage_path,
        log_level=log_level,
        console_log=console_log,
        json_console=json_console,
        plugins=plugins,
        responses_path=responses_path,
    )
    _active_engine.start()
    return _active_engine


def shutdown() -> None:
    """Stop the active engine and close all storage connections."""
    global _active_engine  # noqa: PLW0603
    if _active_engine is not None:
        _active_engine.stop()
        _active_engine = None


def engine(
    config_path:    Optional[str | Path] = None,
    storage_path:   Optional[str | Path] = None,
    log_level:      int  = logging.DEBUG,
    console_log:    bool = False,
    json_console:   bool = True,
    plugins:        Optional[list] = None,
    responses_path: Optional[str | Path] = None,
    use_json_log:   Optional[bool] = None,
) -> MockMeshEngine:
    """Return a context-manager-ready :class:`MockMeshEngine`.

    Accepts the same parameters as :func:`initialize`.

    Example::

        with mockmesh.engine(responses_path="config/overrides/") as mm:
            run_my_app()
            mm.storage.dynamo_put("users", {\"id\": {\"S\": \"u-1\"}})
    """
    if use_json_log is not None:
        console_log  = True
        json_console = use_json_log
    return MockMeshEngine(
        config_path=config_path,
        storage_path=storage_path,
        log_level=log_level,
        console_log=console_log,
        json_console=json_console,
        plugins=plugins,
        responses_path=responses_path,
    )


def register_plugin(plugin: BasePlugin) -> None:
    """Register a custom plugin before calling :func:`initialize`."""
    PluginRegistry.instance().register(plugin)
