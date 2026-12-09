from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, List, Optional

if TYPE_CHECKING:
    from mockmesh.plugins.base import BasePlugin


class PluginRegistry:
    """Ordered collection of plugins.

    Every :class:`~mockmesh.MockMeshEngine` owns one registry;
    ``PluginRegistry.instance()`` returns the registry of the most recently
    started engine (or a staging registry for plugins registered before any
    engine exists).
    """

    _instance: "PluginRegistry | None" = None

    def __init__(self) -> None:
        self._plugins: Dict[str, "BasePlugin"] = {}
        self.owner: Optional[object] = None

    @classmethod
    def instance(cls) -> "PluginRegistry":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def register(self, plugin: "BasePlugin") -> None:
        self._plugins[plugin.name] = plugin

    def unregister(self, name: str) -> Optional["BasePlugin"]:
        return self._plugins.pop(name, None)

    def activate_all(self, config: dict, **kwargs: Any) -> None:
        for plugin in self._plugins.values():
            plugin.activate(config, **kwargs)

    def deactivate_all(self) -> None:
        for plugin in reversed(list(self._plugins.values())):
            plugin.deactivate()

    @property
    def plugins(self) -> List["BasePlugin"]:
        return list(self._plugins.values())

    def get(self, name: str) -> "BasePlugin | None":
        return self._plugins.get(name)

    def __contains__(self, name: object) -> bool:
        return name in self._plugins

    def __len__(self) -> int:
        return len(self._plugins)
