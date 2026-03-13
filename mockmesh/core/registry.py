"""
mockmesh.core.registry
~~~~~~~~~~~~~~~~~~~~~~
Central registry for all MockMesh interceptor plugins.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, List

if TYPE_CHECKING:
    from mockmesh.plugins.base import BasePlugin


class PluginRegistry:
    """Singleton registry for MockMesh plugins."""

    _instance: "PluginRegistry | None" = None

    def __init__(self) -> None:
        self._plugins: Dict[str, "BasePlugin"] = {}

    @classmethod
    def instance(cls) -> "PluginRegistry":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def register(self, plugin: "BasePlugin") -> None:
        self._plugins[plugin.name] = plugin

    def unregister(self, name: str) -> None:
        self._plugins.pop(name, None)

    def activate_all(self, config: dict, **kwargs: Any) -> None:
        """Call activate(config, **kwargs) on every registered plugin.

        Extra kwargs (e.g. ``storage=<StorageManager>``) are forwarded to
        plugins that declare them in their ``activate`` signature.
        """
        import inspect
        for plugin in self._plugins.values():
            sig = inspect.signature(plugin.activate)
            accepted = set(sig.parameters.keys())
            extra = {k: v for k, v in kwargs.items() if k in accepted}
            plugin.activate(config, **extra)

    def deactivate_all(self) -> None:
        for plugin in self._plugins.values():
            plugin.deactivate()

    @property
    def plugins(self) -> List["BasePlugin"]:
        return list(self._plugins.values())

    def get(self, name: str) -> "BasePlugin | None":
        return self._plugins.get(name)
