from __future__ import annotations

import json
from typing import Any, Optional


class FakeHTTPBody:
    def __init__(self, body: bytes, status: int = 200) -> None:
        self._data       = body
        self.status      = status
        self.status_code = status
        self.headers: dict = {}

    def read(self, amt: Optional[int] = None) -> bytes:
        if amt is None:
            result, self._data = self._data, b""
        else:
            result, self._data = self._data[:amt], self._data[amt:]
        return result

    def stream(self, chunk_size: int = 1024, **_: Any):
        yield self._data
        self._data = b""


def make_aws_response(body: dict, status: int = 200) -> Any:
    encoded = json.dumps(body, default=str).encode()
    raw     = FakeHTTPBody(encoded, status)
    try:
        import botocore.awsrequest  # type: ignore
        aws_resp = botocore.awsrequest.AWSResponse(url="", status_code=status, headers={}, raw=raw)
    except Exception:
        aws_resp = raw  # type: ignore[assignment]
    return aws_resp, add_metadata(body, status)


def add_metadata(body: dict, status: int = 200) -> dict:
    result = dict(body)
    result.setdefault("ResponseMetadata", {
        "RequestId":      "mock-request-id",
        "HTTPStatusCode": status,
        "HTTPHeaders":    {},
        "RetryAttempts":  0,
    })
    return result


class FakeAzureResponse:
    def __init__(self, status: int, headers: dict, body: bytes) -> None:
        self.status_code      = status
        self.headers          = headers
        self._body            = body
        self.content_type     = headers.get("Content-Type", "application/json")
        self.internal_request = None

    def body(self) -> bytes:
        return self._body

    def read(self) -> bytes:
        return self._body

    def text(self, encoding: Optional[str] = None) -> str:
        return self._body.decode(encoding or "utf-8")

    def json(self) -> Any:
        return json.loads(self._body or b"{}")

    def stream_download(self, pipeline: Any = None, **kwargs: Any):
        yield self._body
