from __future__ import annotations

import logging
from pathlib import Path
from typing import Callable, Optional

from mockmesh.config.loader import ConfigLoader
from mockmesh.core.logger import configure_logging, get_logger
from mockmesh.core.registry import PluginRegistry
from mockmesh.response.engine import ResponseEngine
from mockmesh.storage.manager import StorageManager


class MockMeshEngine:
    def __init__(
        self,
        config_path:    Optional[str | Path] = None,
        storage_path:   Optional[str | Path] = None,
        log_level:      int  = logging.DEBUG,
        console_log:    bool = False,
        json_console:   bool = True,
        plugins:        Optional[list] = None,
        responses_path: Optional[str | Path] = None,
    ) -> None:
        ws      = Path(storage_path) if storage_path else Path.cwd() / ".mockmesh"
        log_dir = ws / "logs"

        configure_logging(level=log_level, console_log=console_log,
                          json_console=json_console, log_dir=log_dir)
        self._log = get_logger("engine")

        self._responses_path  = Path(responses_path) if responses_path else None
        self._config_path     = config_path
        self._workspace       = ws
        self._registry        = PluginRegistry.instance()
        self._response_engine = ResponseEngine()
        self._storage         = StorageManager(workspace=ws)
        self._active          = False

        if plugins is not None:
            for p in plugins:
                self._registry.register(p)
        else:
            self._register_builtin_plugins()

    def _resolve_responses_folder(self) -> Optional[Path]:
        if self._responses_path is not None:
            if self._responses_path.is_dir():
                self._log.info("Using explicit responses_path",
                               extra={"mm_folder": str(self._responses_path)})
                return self._responses_path
            self._log.warning("responses_path is not a directory — ignored",
                              extra={"mm_path": str(self._responses_path)})

        auto = self._workspace
        if auto.is_dir() and any(auto.glob("*.json")):
            self._log.info("Auto-detected .mockmesh/ responses folder",
                           extra={"mm_folder": str(auto)})
            return auto

        return None

    def start(self) -> None:
        if self._active:
            self._log.warning("MockMesh already active – ignoring start()")
            return

        self._storage.initialize()

        folder = self._resolve_responses_folder()

        from mockmesh.interceptors.loader import find_service_override
        aws_responses      = find_service_override(folder, "aws")
        azure_responses    = find_service_override(folder, "azure")
        kafka_responses    = find_service_override(folder, "kafka")
        rabbitmq_responses = find_service_override(folder, "rabbitmq")

        self._config_loader = ConfigLoader(
            user_config_path=self._config_path,
            responses_folder=folder,
        )

        resolver    = self._config_loader.load()
        self._response_engine.load(resolver)
        flat_config = self._config_loader.load_flat()

        self._registry.activate_all(
            flat_config,
            storage=self._storage,
            aws_responses=aws_responses,
            azure_responses=azure_responses,
            kafka_responses=kafka_responses,
            rabbitmq_responses=rabbitmq_responses,
        )
        self._active = True
        self._log.info("MockMesh started", extra={
            "mm_plugins":          [p.name for p in self._registry.plugins],
            "mm_config":           str(self._config_path or "built-in defaults"),
            "mm_responses_folder": str(folder or "built-in defaults"),
            "mm_workspace":        str(self._storage.workspace),
        })

    def stop(self) -> None:
        if not self._active:
            return
        self._registry.deactivate_all()
        self._storage.close()
        self._active = False
        self._log.info("MockMesh stopped")

    def __enter__(self) -> "MockMeshEngine":
        self.start(); return self

    def __exit__(self, *_: object) -> None:
        self.stop()

    @property
    def response_engine(self) -> ResponseEngine:
        return self._response_engine

    @property
    def storage(self) -> StorageManager:
        return self._storage

    def add_dynamic_handler(self, match_key: str,
                             handler: Callable[..., dict]) -> None:
        self._response_engine.register_dynamic(match_key, handler)
        self._log.debug("Dynamic handler registered",
                        extra={"mm_match_key": match_key})

    def _register_builtin_plugins(self) -> None:
        from mockmesh.interceptors.http     import HttpInterceptor
        from mockmesh.interceptors.aws      import AwsInterceptor
        from mockmesh.interceptors.azure    import AzureInterceptor
        from mockmesh.interceptors.kafka    import KafkaInterceptor
        from mockmesh.interceptors.rabbitmq import RabbitMQInterceptor

        for p in [
            HttpInterceptor(self._response_engine),
            AwsInterceptor(self._response_engine),
            AzureInterceptor(self._response_engine),
            KafkaInterceptor(self._response_engine),
            RabbitMQInterceptor(self._response_engine),
        ]:
            self._registry.register(p)
