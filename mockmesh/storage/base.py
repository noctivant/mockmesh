"""
mockmesh.storage.base
~~~~~~~~~~~~~~~~~~~~~
Abstract base class that every storage backend must implement.

All backends share the same five CRUD primitives so that higher-level code
(interceptors, the storage manager) can treat any backend identically.

Implementing a new backend
--------------------------
Subclass :class:`BaseStorage` and implement the five abstract methods::

    from mockmesh.storage.base import BaseStorage

    class MyBackend(BaseStorage):
        backend_type = "my_backend"

        def initialize(self) -> None: ...
        def put(self, collection, key, value) -> None: ...
        def get(self, collection, key) -> dict | None: ...
        def delete(self, collection, key) -> bool: ...
        def list(self, collection, prefix="") -> list[dict]: ...
        def query(self, collection, **filters) -> list[dict]: ...
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, Dict, List, Optional


class BaseStorage(ABC):
    """Abstract storage backend.

    Args:
        root: The ``.mockmesh/`` workspace root directory.
    """

    #: Override in subclasses with a stable identifier (e.g. ``"sql"``).
    backend_type: str = "base"

    def __init__(self, root: Path) -> None:
        self.root = root
        self._ready = False

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    @abstractmethod
    def initialize(self) -> None:
        """Create necessary files/directories and open connections.

        Called once by the :class:`~mockmesh.storage.manager.StorageManager`
        before any read/write operations are issued.
        """

    def close(self) -> None:
        """Release any held resources (file handles, DB connections).

        The default implementation is a no-op; override if needed.
        """

    # ------------------------------------------------------------------
    # CRUD primitives
    # ------------------------------------------------------------------

    @abstractmethod
    def put(self, collection: str, key: str, value: Dict[str, Any]) -> None:
        """Write or replace *value* at *collection*/*key*.

        Args:
            collection: Logical grouping (table name, bucket, namespace …).
            key:        Record identifier.
            value:      JSON-serialisable dict to store.
        """

    @abstractmethod
    def get(self, collection: str, key: str) -> Optional[Dict[str, Any]]:
        """Read the value stored at *collection*/*key*.

        Args:
            collection: Logical grouping.
            key:        Record identifier.

        Returns:
            The stored dict or ``None`` if not found.
        """

    @abstractmethod
    def delete(self, collection: str, key: str) -> bool:
        """Remove the record at *collection*/*key*.

        Returns:
            ``True`` if the record existed and was deleted, ``False`` otherwise.
        """

    @abstractmethod
    def list(self, collection: str, prefix: str = "") -> List[Dict[str, Any]]:
        """Return all records in *collection*, optionally filtered by key prefix.

        Args:
            collection: Logical grouping.
            prefix:     Only return records whose key starts with *prefix*.

        Returns:
            List of ``{"key": …, "value": …}`` dicts.
        """

    @abstractmethod
    def query(self, collection: str, **filters: Any) -> List[Dict[str, Any]]:
        """Return records in *collection* matching *filters*.

        Each kwarg is a ``field=value`` equality filter applied to the
        stored dict values.

        Args:
            collection: Logical grouping.
            **filters:  Key=value equality predicates.

        Returns:
            Matching records as ``{"key": …, "value": …}`` dicts.
        """

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def __repr__(self) -> str:  # pragma: no cover
        return f"<{self.__class__.__name__} root={self.root}>"
