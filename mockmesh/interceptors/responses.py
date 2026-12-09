from __future__ import annotations

import json
from typing import Any, Generator, Optional

from mockmesh.core.call import Reply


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

    def stream(self, chunk_size: int = 1024, **_: Any) -> Generator[bytes, None, None]:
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


class FakeAzureResponse(Reply):
    """What the Azure emulators return: a :class:`~mockmesh.core.call.Reply`.

    The extra attributes (``status_code``, ``content``, ``text()`` …) keep
    code written against the former azure-core-level response working.
    """

    def __init__(self, status: int, headers: dict, body: Any, method: str = "PUT") -> None:
        super().__init__(int(status), dict(headers or {}), body)
        self.method = method

    @property
    def status_code(self) -> int:
        return self.status

    @property
    def content_type(self) -> str:
        return self.headers.get("Content-Type", "application/json")

    def read(self) -> bytes:
        return self.content

    def text(self, encoding: Optional[str] = None) -> str:
        return self.content.decode(encoding or "utf-8")

    def json(self) -> Any:
        return json.loads(self.content or b"{}")

    def raise_for_status(self) -> None:
        if self.status >= 400:
            raise Exception(f"Azure mock HTTP {self.status}")

    def close(self) -> None:
        pass
