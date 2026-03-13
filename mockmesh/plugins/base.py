"""
mockmesh.plugins.base
~~~~~~~~~~~~~~~~~~~~~
Abstract base class and typed protocol for all MockMesh interceptor plugins.

``BasePlugin`` is the concrete ABC that every interceptor inherits from.
``InterceptorProtocol`` is a :pep:`544` structural protocol that describes the
minimal interface required of any interceptor, including third-party ones that
may not inherit from ``BasePlugin``.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Optional, Protocol, runtime_checkable

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine
    from mockmesh.storage.manager import StorageManager


# ---------------------------------------------------------------------------
# Structural protocol — duck-typing contract for any interceptor
# ---------------------------------------------------------------------------

@runtime_checkable
class InterceptorProtocol(Protocol):
    """Minimal structural protocol satisfied by any MockMesh interceptor.

    An object satisfies this protocol if it exposes ``name``, ``activate``,
    ``deactivate``, and ``is_active``.  No inheritance is required, making
    this suitable for third-party plugins.
    """

    name: str

    def activate(self, config: dict, **kwargs) -> None:
        """Patch the target library and start intercepting calls."""
        ...

    def deactivate(self) -> None:
        """Restore the original library behaviour."""
        ...

    def is_active(self) -> bool:
        """Return ``True`` if this interceptor is currently patched."""
        ...


# ---------------------------------------------------------------------------
# Abstract base class — inherit for first-party interceptors
# ---------------------------------------------------------------------------

class BasePlugin(ABC):
    """Abstract base class for all MockMesh interceptor plugins.

    Subclasses **must** define ``name``, ``activate``, and ``deactivate``.

    Attributes
    ----------
    response_engine:
        Shared response resolver injected at construction time.
    storage:
        Optional :class:`~mockmesh.storage.manager.StorageManager`
        set by :meth:`activate` when the interceptor needs persistence.
    _active:
        Internal flag managed by ``activate`` / ``deactivate``.
    """

    #: Unique interceptor identifier — override in every subclass.
    name: str = "base"

    def __init__(self, response_engine: "ResponseEngine") -> None:
        self.response_engine = response_engine
        self.storage: Optional["StorageManager"] = None
        self._active = False

    @abstractmethod
    def activate(self, config: dict, **kwargs) -> None:
        """Patch the target library.

        Accept ``storage`` and any service-specific kwargs
        (e.g. ``aws_responses``, ``azure_responses``) via ``**kwargs``.
        """

    @abstractmethod
    def deactivate(self) -> None:
        """Restore the original library behaviour."""

    def is_active(self) -> bool:
        """Return ``True`` if this interceptor is currently patched."""
        return self._active

    def __repr__(self) -> str:  # pragma: no cover
        return f"<{self.__class__.__name__} name={self.name!r} active={self._active}>"
