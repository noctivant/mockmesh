from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional, Union

from mockmesh.config.resolver import ConfigResolver, Resolution
from mockmesh.core.call import Reply
from mockmesh.core.logger import get_logger

_log = get_logger("response")


@dataclass
class MockResponse(Reply):
    """A :class:`~mockmesh.core.call.Reply` that remembers which rule tier produced it."""

    tier: str = "generic"

    def resolve_body(self, **context: Any) -> Any:
        return self.body

    @classmethod
    def from_resolution(cls, res: Resolution) -> "MockResponse":
        return cls(status=res.status, headers=dict(res.headers), body=res.body, tier=res.tier.value)


class ResponseEngine:
    """Answers "what should this request return?" from the loaded rules."""

    def __init__(self, resolver: Optional[ConfigResolver] = None) -> None:
        self._resolver = resolver or ConfigResolver(rules={})

    def load(self, config: Union[ConfigResolver, dict]) -> None:
        """Load a :class:`ConfigResolver` or a ``{section: {"rules": [...]}}`` dict."""
        if isinstance(config, ConfigResolver):
            self._resolver = config
            return
        rules = {
            section: [dict(r, _tier="user") for r in data["rules"]]
            for section, data in config.items()
            if isinstance(data, dict) and isinstance(data.get("rules"), list)
        }
        self._resolver = ConfigResolver(rules=rules)

    @property
    def resolver(self) -> ConfigResolver:
        return self._resolver

    rules = resolver

    def resolve_http(self, url: str, method: str, **ctx: Any) -> MockResponse:
        res = self._resolver.resolve_http(url, method, **ctx)
        _log.debug("HTTP resolved", extra={"mm_url": url, "mm_method": method, "mm_tier": res.tier.value})
        return MockResponse.from_resolution(res)

    def resolve_aws(self, service: str, operation: str, **ctx: Any) -> MockResponse:
        return MockResponse.from_resolution(self._resolver.resolve_aws(service, operation, **ctx))

    def resolve_gcp(self, service: str, operation: str, **ctx: Any) -> MockResponse:
        return MockResponse.from_resolution(self._resolver.resolve_gcp(service, operation, **ctx))

    def resolve_azure(self, service: str, operation: str, **ctx: Any) -> MockResponse:
        return MockResponse.from_resolution(self._resolver.resolve_azure(service, operation, **ctx))

    def resolve_kafka(self, topic: str, **ctx: Any) -> dict:
        """The raw matching rule (``{}`` if none)."""
        return self._resolver.resolve_kafka(topic, **ctx)[1]

    def resolve_rabbitmq(self, queue: str = "", exchange: str = "", **ctx: Any) -> dict:
        return self._resolver.resolve_rabbitmq(queue, exchange, **ctx)[1]
