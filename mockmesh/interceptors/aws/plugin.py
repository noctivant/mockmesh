"""AWS interceptor: answers every botocore call locally.

botocore is hooked at the SDK level (after parameter validation, before
signing/sending), so handlers and rules see the parsed API parameters.

Resolution order for a call such as ``s3.get_object`` – steps 1-2 are the
shared pipeline (:mod:`mockmesh.core.pipeline`), 3-5 the AWS emulator:

1. a handler registered with ``register_handler("aws", "s3.GetObject", ...)``
2. a matching *user* rule (``config_path`` / responses folder)
3. the stateful service emulators (S3, DynamoDB, SQS, SSM, Secrets Manager,
   ElastiCache, RDS – extend with :func:`register_service`)
4. the per-operation defaults in ``defaults/aws.json`` (overridable per folder)
5. a matching built-in rule, then a generic ``{"mocked": true}`` body

Responses are converted to the types botocore would return (``StreamingBody``,
``datetime``, ``bytes`` …). Error rules (``status >= 300``) raise the same
``ClientError`` subclasses a real call would.
"""
from __future__ import annotations

import copy
import os
from typing import TYPE_CHECKING, Any, Callable, Dict, Optional, Tuple

from mockmesh.config.loader import DEFAULTS_DIR, load_json
from mockmesh.core.call import Call, annotate
from mockmesh.core.logger import get_logger
from mockmesh.interceptors.aws import protocol
from mockmesh.interceptors.aws.dynamo import handle_dynamodb
from mockmesh.interceptors.aws.messaging import handle_events, handle_kinesis, handle_sns
from mockmesh.interceptors.aws.misc import handle_elasticache, handle_secretsmanager, handle_ssm
from mockmesh.interceptors.aws.protocol import (
    PARAMS_KEY,
    AwsServiceError,
    api_params,
    coerce_output,
    normalise_error,
)
from mockmesh.interceptors.aws.rds import handle_rds
from mockmesh.interceptors.aws.s3 import handle_s3
from mockmesh.interceptors.aws.sqs import handle_sqs
from mockmesh.interceptors.responses import make_aws_response
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine

_log = get_logger("interceptors.aws")

StorageHandler = Callable[..., Optional[dict]]

STORAGE_HANDLERS: Dict[str, StorageHandler] = {
    "s3": handle_s3,
    "dynamodb": handle_dynamodb,
    "sqs": handle_sqs,
    "sns": handle_sns,
    "events": handle_events,
    "kinesis": handle_kinesis,
    "ssm": handle_ssm,
    "secretsmanager": handle_secretsmanager,
    "elasticache": handle_elasticache,
    "rds": handle_rds,
}


#: Strict mode: the error a read gets when the emulator holds nothing for it.
NOT_FOUND: Dict[Tuple[str, str], Tuple[str, str, int]] = {
    ("s3", "GetObject"): ("NoSuchKey", "The specified key does not exist.", 404),
    ("s3", "HeadObject"): ("404", "Not Found", 404),
    ("s3", "CopyObject"): ("NoSuchKey", "The specified key does not exist.", 404),
    ("ssm", "GetParameter"): ("ParameterNotFound", "", 400),
    ("ssm", "GetParameters"): ("ParameterNotFound", "", 400),
    ("secretsmanager", "GetSecretValue"):
        ("ResourceNotFoundException", "Secrets Manager can't find the specified secret.", 400),
    ("secretsmanager", "DescribeSecret"):
        ("ResourceNotFoundException", "Secrets Manager can't find the specified secret.", 400),
    ("secretsmanager", "DeleteSecret"):
        ("ResourceNotFoundException", "Secrets Manager can't find the specified secret.", 400),
}

#: Strict mode: checks made *before* an emulator that would otherwise invent an answer.
EXISTS: Dict[Tuple[str, str], Callable[[Any, dict], bool]] = {
    ("sqs", "GetQueueUrl"): lambda sm, p: sm.sqs_get_queue(p.get("QueueName", "")) is not None,
}
_QUEUE_MISSING = ("QueueDoesNotExist", "The specified queue does not exist.", 400)


def _error_body(err: AwsServiceError, operation_model: Any) -> dict:
    """``err.body()`` with the error code the service model uses on the wire.

    Errors may be raised by shape name (``QueueDoesNotExist``); services on the
    query protocol send another code (``AWS.SimpleQueueService.NonExistentQueue``),
    which is what botocore maps to ``client.exceptions.QueueDoesNotExist``.
    """
    body = err.body()
    try:
        shape = operation_model.service_model.shape_for(err.code)
        code = (shape.metadata.get("error") or {}).get("code")
    except Exception:  # noqa: BLE001 – not a modelled error shape
        code = None
    if code and code != err.code:
        body["Error"] = {**body.get("Error", {}), "Code": code}
    return body


def register_service(service: str, handler: StorageHandler) -> None:
    """Add (or replace) the emulator of an AWS service.

    ``handler(storage, request_dict, operation, params)`` returns the response
    body as a dict, ``None`` for "not handled" (defaults apply), or raises
    :class:`~mockmesh.AwsServiceError`.
    """
    STORAGE_HANDLERS[service.lower()] = handler


_TARGET_PARAMS = ("Bucket", "TableName", "QueueUrl", "QueueName", "FunctionName", "TopicArn",
                  "SecretId", "Name", "Names", "StreamName", "DBInstanceIdentifier", "ClusterName",
                  "CacheClusterId", "ReplicationGroupId", "LogGroupName", "RoleName")


def _target(params: dict) -> str:
    for key in _TARGET_PARAMS:
        value = params.get(key)
        if isinstance(value, str) and value:
            if key == "Bucket" and isinstance(params.get("Key"), str):
                return f"{value}/{params['Key']}"
            return value
    return ""


def _service_name(operation_model: Any) -> str:
    try:
        return operation_model.service_model.service_name.lower()
    except AttributeError:
        return "unknown"


class AwsInterceptor(BasePlugin):
    name = "aws"
    rule_fields = frozenset({"service", "operation"})

    def __init__(self, response_engine: Optional["ResponseEngine"] = None) -> None:
        super().__init__(response_engine)
        self.defaults = load_json(DEFAULTS_DIR / "aws.json", "map")  # replaced on activate()
        self._region_env_set = False

    # ------------------------------------------------------------------
    # Patching
    # ------------------------------------------------------------------

    def patch(self) -> None:
        import botocore.client
        import botocore.endpoint

        config = self.defaults.get("_config") or {}
        protocol.SETTINGS.update({k: v for k, v in config.items() if isinstance(v, str)})

        # Clients need a region to be created; provide the mock default if none is configured.
        if not (os.environ.get("AWS_DEFAULT_REGION") or os.environ.get("AWS_REGION")):
            os.environ["AWS_DEFAULT_REGION"] = protocol.SETTINGS.get("region", "us-east-1")
            self._region_env_set = True

        original_convert = botocore.client.BaseClient._convert_to_request_dict

        def _convert_to_request_dict(client: Any, *args: Any, **kwargs: Any) -> dict:
            request_dict = original_convert(client, *args, **kwargs)
            params = kwargs.get("api_params", args[0] if args else None)
            ctx = request_dict.get("context")
            if isinstance(ctx, dict) and isinstance(params, dict):
                ctx[PARAMS_KEY] = params
            return request_dict

        self._patches.patch(botocore.client.BaseClient, "_convert_to_request_dict", _convert_to_request_dict)
        self._patches.patch(botocore.endpoint.Endpoint, "make_request",
                            self._make_request_wrapper(botocore.endpoint.Endpoint.make_request))
        _log.info("AWS interceptor activated")

    def unpatch(self) -> None:
        if self._region_env_set:
            os.environ.pop("AWS_DEFAULT_REGION", None)
            self._region_env_set = False

    def _make_request_wrapper(self, original: Callable[..., Any]) -> Callable[..., Any]:
        interceptor = self

        def make_request(endpoint: Any, operation_model: Any, request_dict: dict) -> Tuple[Any, dict]:
            service = _service_name(operation_model)
            operation = operation_model.name
            params = api_params(request_dict)
            try:
                return interceptor._intercept_request(endpoint, operation_model, request_dict,
                                                      service, operation, params, original)
            except AwsServiceError as err:  # raised by a custom handler
                return make_aws_response(normalise_error(_error_body(err, operation_model), err.status), err.status)

        return make_request

    def _intercept_request(self, endpoint: Any, operation_model: Any, request_dict: dict, service: str,
                           operation: str, params: dict, original: Callable[..., Any]) -> Tuple[Any, dict]:
        call = Call(
            provider="aws", operation=operation, service=service, target=_target(params),
            fields={"service": service, "operation": operation, "target": _target(params)}, params=params,
            aliases=(f"{service}.{operation}", f"{service}:{operation}"),
            context={
                "service": service, "operation": operation, "params": params,
                "operation_model": operation_model, "request_dict": request_dict,
                "storage": self.storage,
            },
        )
        return self.intercept(
            operation,
            self._handle,
            operation_model, request_dict,
            call=call,
            original=original,
            original_args=(endpoint, operation_model, request_dict),
            generic=make_aws_response({"mocked": True, "service": service, "operation": operation}),
            adapt=lambda result: self._adapt_custom(result, operation_model),
            from_rule=lambda rule: self._from_rule(rule, operation_model),
        )

    @staticmethod
    def _from_rule(rule: Any, operation_model: Any) -> Tuple[Any, dict]:
        body, status = copy.deepcopy(rule.body) or {}, rule.status
        if status >= 300:
            return make_aws_response(normalise_error(body, status), status)
        return make_aws_response(coerce_output(body, operation_model), status)

    # ------------------------------------------------------------------
    # Handling
    # ------------------------------------------------------------------

    @staticmethod
    def _adapt_custom(result: Any, operation_model: Any) -> Any:
        """Custom handlers may return a plain dict or a ``make_aws_response`` tuple."""
        if isinstance(result, tuple) and len(result) == 2 and isinstance(result[1], dict):
            http, parsed = result
            if getattr(http, "status_code", 200) < 300:
                parsed = coerce_output(parsed, operation_model)
            return http, parsed
        if isinstance(result, dict):
            status = int(result.pop("__status__", 200)) if "__status__" in result else 200
            body = normalise_error(result, status) if status >= 300 else coerce_output(result, operation_model)
            return make_aws_response(body, status)
        return result

    def _handle(self, operation_model: Any, request_dict: dict) -> Tuple[Any, dict]:
        service = _service_name(operation_model)
        operation = operation_model.name
        try:
            body, status, source = self._resolve(service, operation, api_params(request_dict), request_dict)
        except AwsServiceError as err:
            body, status, source = _error_body(err, operation_model), err.status, "state"
        annotate(source=source, status=status)
        if status >= 300:
            return make_aws_response(normalise_error(body, status), status)
        return make_aws_response(coerce_output(body or {}, operation_model), status)

    def _resolve(self, service: str, operation: str, params: dict, request_dict: dict) -> Tuple[dict, int, str]:
        """The emulator: stored state → per-operation defaults → built-in rule → generic body."""
        handler = STORAGE_HANDLERS.get(service)
        if handler is not None and self.storage_ready:
            strict = self.strict
            exists = EXISTS.get((service, operation))
            if strict and exists is not None and not exists(self.storage, params):
                raise AwsServiceError(*_QUEUE_MISSING)
            result = handler(self.storage, request_dict, operation, params)
            if result is not None:
                return result, 200, "state"
            if strict and (service, operation) in NOT_FOUND:
                raise AwsServiceError(*NOT_FOUND[(service, operation)])

        service_defaults = self.defaults.get(service) or {}
        if operation in service_defaults:
            return copy.deepcopy(service_defaults[operation]), 200, "default"

        rule = self.rules.match("aws", {"service": service, "operation": operation})
        if rule is not None and rule.body is not None:
            return copy.deepcopy(rule.body), rule.status, "default-rule"

        return {"mocked": True, "service": service, "operation": operation}, 200, "generic"
