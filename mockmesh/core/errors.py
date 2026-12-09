from __future__ import annotations

from typing import Any, Dict


class MockMeshError(Exception):
    pass


class ConfigError(MockMeshError, ValueError):
    """The rules/configuration given to MockMesh are invalid. ``problems`` lists every issue."""

    def __init__(self, problems: "list[str] | str") -> None:
        self.problems = [problems] if isinstance(problems, str) else list(problems)
        super().__init__("Invalid MockMesh configuration:\n  - " + "\n  - ".join(self.problems))


class ServiceError(MockMeshError):
    """Raise from a custom handler to make the mocked service answer with an error.

    Unlike other exceptions it is not treated as a handler failure: it reaches
    the interceptor, which turns it into the provider's native error response.
    """


def mark_service_error(exc: BaseException) -> BaseException:
    """Flag a *native* exception (e.g. ``psycopg2.IntegrityError``) as the emulated service's answer.

    The pipeline re-raises flagged exceptions unchanged instead of treating
    them as emulator failures subject to the fallback policy.
    """
    try:
        exc.mockmesh_service_error = True  # type: ignore[attr-defined]
    except AttributeError:  # pragma: no cover – exceptions with __slots__
        pass
    return exc


def is_service_error(exc: BaseException) -> bool:
    return isinstance(exc, ServiceError) or bool(getattr(exc, "mockmesh_service_error", False))


class AwsServiceError(ServiceError):
    """A modeled AWS error, e.g. ``AwsServiceError("NoSuchKey", "…", status=404)``.

    boto3 raises the matching ``ClientError`` subclass (``s3.exceptions.NoSuchKey``,
    ``ConditionalCheckFailedException`` …). Extra keyword arguments are added to
    the error body (e.g. ``CancellationReasons``).
    """

    def __init__(self, code: str, message: str = "", status: int = 400, **extra: Any) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message or code
        self.status = status
        self.extra = extra

    def body(self) -> Dict[str, Any]:
        return {"Error": {"Code": self.code, "Message": self.message}, "Message": self.message, **self.extra}


class InterceptError(MockMeshError):

    def __init__(self, provider: str, operation: str, cause: Exception) -> None:
        self.provider = provider
        self.operation = operation
        self.cause = cause
        super().__init__(
            f"MockMesh interceptor error [{provider}/{operation}]: {cause}"
        )


class UnknownOperationError(InterceptError):
    """Strict mode: nothing configured or emulated answers this operation
    (no handler, no rule, no stored state, no built-in default)."""

    def __init__(self, provider: str, operation: str) -> None:
        super().__init__(
            provider,
            operation,
            cause=ValueError(f"Unknown operation: {operation}"),
        )
