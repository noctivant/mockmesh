from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional

from mockmesh.core.logger import get_logger
from mockmesh.interceptors.aws.dynamo import handle_dynamodb
from mockmesh.interceptors.aws.misc import handle_elasticache, handle_secretsmanager, handle_ssm
from mockmesh.interceptors.aws.s3 import handle_s3, read_body
from mockmesh.interceptors.aws.sqs import handle_sqs
from mockmesh.interceptors.loader import load_json, merge_override
from mockmesh.interceptors.responses import make_aws_response
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine
    from mockmesh.storage.manager import StorageManager

_log = get_logger("interceptors.aws")

_DEFAULTS_JSON  = Path(__file__).parent.parent.parent / "defaults" / "aws.json"
_DEFAULT_BODIES: dict = load_json(_DEFAULTS_JSON, "map")


def _reload_bodies(override_path: Optional[str] = None) -> dict:
    return merge_override(load_json(_DEFAULTS_JSON, "map"), override_path, "map")  # type: ignore[return-value]


def _get_service(op_model: Any) -> str:
    for attr in ("service_model.service_name", "service_model.endpoint_prefix"):
        try:
            obj = op_model
            for part in attr.split("."):
                obj = getattr(obj, part)
            return obj.lower()
        except Exception:
            pass
    return "unknown"


def _get_operation(op_model: Any) -> str:
    try:
        return op_model.name
    except Exception:
        return "Unknown"


def _is_generic_fallback(body: Any) -> bool:
    return isinstance(body, dict) and body.get("source") == "generic-fallback"


class AwsInterceptor(BasePlugin):
    name = "aws"

    def __init__(self, response_engine: "ResponseEngine") -> None:
        super().__init__(response_engine)
        self._original_make_request: Any = None

    def activate(
        self,
        config: dict,
        storage: Optional["StorageManager"] = None,
        aws_responses: Optional[str] = None,
        **_: Any,
    ) -> None:
        self.storage = storage
        global _DEFAULT_BODIES
        _DEFAULT_BODIES = _reload_bodies(aws_responses)
        try:
            import botocore.endpoint  # type: ignore
        except ImportError:
            _log.info("botocore not installed – AWS interceptor skipped")
            return
        self._patch()
        self._active = True
        _log.info("AWS interceptor activated",
                  extra={"mm_patched": "botocore.endpoint.Endpoint.make_request"})

    def deactivate(self) -> None:
        if not self._active:
            return
        self._unpatch()
        self._active = False
        _log.info("AWS interceptor deactivated")

    def _patch(self) -> None:
        import botocore.endpoint  # type: ignore
        self._original_make_request = botocore.endpoint.Endpoint.make_request
        interceptor = self

        def _intercept(endpoint_self: Any, operation_model: Any, request_dict: dict) -> tuple:
            return interceptor._handle_request(operation_model, request_dict)

        botocore.endpoint.Endpoint.make_request = _intercept  # type: ignore

    def _unpatch(self) -> None:
        if self._original_make_request is None:
            return
        try:
            import botocore.endpoint  # type: ignore
            botocore.endpoint.Endpoint.make_request = self._original_make_request
            self._original_make_request = None
        except ImportError:
            pass

    def _handle_request(self, operation_model: Any, request_dict: dict) -> tuple:
        service   = _get_service(operation_model)
        operation = _get_operation(operation_model)

        mock        = self.response_engine.resolve_aws(service=service, operation=operation)
        config_body = mock.resolve_body(service=service, operation=operation)
        if config_body and not _is_generic_fallback(config_body) and mock.tier == "user":
            _log.info("AWS intercepted (user config rule)",
                      extra={"mm_service": service, "mm_operation": operation})
            return make_aws_response(config_body)

        if self.storage and self.storage._ready:
            result = self._dispatch_storage(request_dict, service, operation)
            if result is not None:
                _log.info("AWS intercepted (storage)",
                          extra={"mm_service": service, "mm_operation": operation})
                return make_aws_response(result)

        svc_map = _DEFAULT_BODIES.get(service, {})
        if operation in svc_map:
            _log.info("AWS intercepted (default body)",
                      extra={"mm_service": service, "mm_operation": operation})
            return make_aws_response(svc_map[operation])

        if config_body and not _is_generic_fallback(config_body):
            _log.info("AWS intercepted (default config rule)",
                      extra={"mm_service": service, "mm_operation": operation})
            return make_aws_response(config_body)

        _log.info("AWS intercepted (generic fallback)",
                  extra={"mm_service": service, "mm_operation": operation})
        return make_aws_response({"mocked": True, "service": service, "operation": operation})

    def _dispatch_storage(self, req: dict, service: str, operation: str) -> Optional[dict]:
        sm = self.storage
        handlers = {
            "s3":             handle_s3,
            "dynamodb":       handle_dynamodb,
            "sqs":            handle_sqs,
            "ssm":            handle_ssm,
            "secretsmanager": handle_secretsmanager,
            "elasticache":    handle_elasticache,
        }
        handler = handlers.get(service)
        return handler(sm, req, operation) if handler else None
