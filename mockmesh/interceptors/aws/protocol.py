"""Glue between botocore and MockMesh handlers.

* :func:`api_params` – the original keyword arguments of the client call
  (``s3.put_object(Bucket=..., Key=...)``), independent of wire protocol.
* :func:`coerce_output` – converts a JSON-ish response dict into what
  botocore's own parser would have produced for the operation: streaming
  payloads become ``StreamingBody``, timestamps ``datetime``, blobs ``bytes``.
"""
from __future__ import annotations

import base64
import binascii
import io
import json
import re
from typing import Any, Dict, Optional
from urllib.parse import parse_qsl

from mockmesh.core.errors import AwsServiceError  # noqa: F401  (re-exported)
from mockmesh.interceptors.common import parse_request_body

PARAMS_KEY = "mockmesh_api_params"

# Values from the ``_config`` section of aws.json (set when the interceptor activates).
SETTINGS: Dict[str, Any] = {"account_id": "123456789012", "region": "us-east-1"}


def account_id() -> str:
    return str(SETTINGS.get("account_id") or "123456789012")


def region_for(request_dict: Optional[dict] = None) -> str:
    """The client's region if known, else the configured default region."""
    ctx = (request_dict or {}).get("context") or {}
    return ctx.get("client_region") or str(SETTINGS.get("region") or "us-east-1")


def api_params(request_dict: dict) -> Dict[str, Any]:
    """Return the API parameters for a botocore ``request_dict``."""
    ctx = request_dict.get("context") or {}
    params = ctx.get(PARAMS_KEY)
    if isinstance(params, dict):
        return params
    raw = parse_request_body(request_dict)
    if not raw:
        return {}
    text = raw.decode("utf-8", errors="replace").strip()
    if text.startswith("{"):
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return {}
    return dict(parse_qsl(text, keep_blank_values=True))


# ---------------------------------------------------------------------------
# Output coercion
# ---------------------------------------------------------------------------

def to_bytes(value: Any) -> bytes:
    """Bytes for a blob value given in config/handlers.

    Strings are base64-decoded when they are valid base64 (the documented
    format for blobs in JSON config) and UTF-8 encoded otherwise; dicts and
    lists are JSON-encoded.
    """
    if value is None:
        return b""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, str):
        decoded = _decode_base64(value.strip())
        return decoded if decoded is not None else value.encode("utf-8")
    if hasattr(value, "read"):
        data = value.read()
        return data if isinstance(data, bytes) else str(data).encode("utf-8")
    if isinstance(value, (dict, list)):
        return json.dumps(value, default=str).encode("utf-8")
    return str(value).encode("utf-8")


_B64_RE = re.compile(r"[A-Za-z0-9+/]+={0,2}")


def _decode_base64(text: str) -> Optional[bytes]:
    """Decode ``text`` if it is (very likely) base64, else ``None``.

    Short words such as ``"test"`` are technically valid base64; they are
    treated as text unless they decode to UTF-8 or look like real encoded
    binary (padding, digits or ``+``/``/`` and a reasonable length).
    """
    if not text or len(text) % 4 or not _B64_RE.fullmatch(text):
        return None
    try:
        decoded = base64.b64decode(text, validate=True)
    except (binascii.Error, ValueError):
        return None
    try:
        decoded.decode("utf-8")
        return decoded
    except UnicodeDecodeError:
        pass
    if text.endswith("=") or (len(text) >= 16 and any(c in text for c in "+/0123456789")):
        return decoded
    return None


def streaming_body(data: bytes) -> Any:
    from botocore.response import StreamingBody

    return StreamingBody(io.BytesIO(data), len(data))


def coerce_output(parsed: Dict[str, Any], operation_model: Any) -> Dict[str, Any]:
    shape = getattr(operation_model, "output_shape", None)
    if shape is None or not isinstance(parsed, dict):
        return parsed
    payload_name = shape.serialization.get("payload")
    payload_shape = shape.members.get(payload_name) if payload_name else None
    streaming = (
        payload_shape is not None
        and payload_shape.type_name == "blob"
        and not payload_shape.serialization.get("eventstream")
    )
    out = {}
    for key, value in parsed.items():
        member = shape.members.get(key)
        if streaming and key == payload_name:
            out[key] = value if hasattr(value, "read") else streaming_body(to_bytes(value))
        elif member is not None:
            out[key] = _coerce(value, member)
        else:
            out[key] = value
    if streaming and payload_name not in out and payload_shape.serialization.get("streaming", True):
        # botocore always provides a body for streaming payloads (e.g. S3 GetObject).
        if getattr(operation_model, "has_streaming_output", False):
            out[payload_name] = streaming_body(b"")
    return out


def _coerce(value: Any, shape: Any) -> Any:
    if value is None:
        return None
    t = shape.type_name
    try:
        if t == "structure":
            if not isinstance(value, dict):
                return value
            return {k: (_coerce(v, shape.members[k]) if k in shape.members else v) for k, v in value.items()}
        if t == "list":
            return [_coerce(v, shape.member) for v in value] if isinstance(value, list) else value
        if t == "map":
            return {k: _coerce(v, shape.value) for k, v in value.items()} if isinstance(value, dict) else value
        if t == "blob":
            return to_bytes(value)
        if t == "timestamp":
            if isinstance(value, (str, int, float)) and not isinstance(value, bool):
                from botocore.utils import parse_timestamp

                return parse_timestamp(value)
            return value
        if t in ("integer", "long"):
            if isinstance(value, bool):
                return value
            if isinstance(value, (str, float)):
                return int(float(value))
            return value
        if t in ("float", "double"):
            return float(value) if isinstance(value, (str, int)) and not isinstance(value, bool) else value
        if t == "boolean":
            if isinstance(value, str):
                return value.strip().lower() == "true"
            return value
        if t == "string":
            if isinstance(value, (dict, list)):
                return json.dumps(value)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                return str(value)
            return value
    except (TypeError, ValueError):
        return value
    return value


def normalise_error(body: Optional[Dict[str, Any]], status: int) -> Dict[str, Any]:
    """Ensure a non-2xx body has the ``Error`` structure botocore expects."""
    body = dict(body or {})
    if "Error" not in body:
        code = body.get("Code") or body.get("code") or body.get("__type") or f"Http{status}"
        message = body.get("Message") or body.get("message") or ""
        body["Error"] = {"Code": str(code), "Message": str(message)}
    return body
