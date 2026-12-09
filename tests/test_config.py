import json

import pytest

from mockmesh.config.loader import (
    ConfigLoader,
    load_all_provider_defaults,
    resolve_config_placeholders,
)
from mockmesh.config.resolver import ConfigResolver, ResolutionTier
from mockmesh.core.fallback import FallbackConfig, call_flexibly, find_custom_handler


def test_builtin_defaults_load_and_resolve_placeholders():
    defaults = load_all_provider_defaults()
    for provider in ("aws", "azure", "gcp", "kafka", "rabbitmq", "mongodb", "redis", "sql"):
        assert provider in defaults, provider
    assert "{_config." not in json.dumps(defaults)


def test_placeholders():
    doc = {"arn": "arn:aws:s3:{_config.region}:x", "n": ["{_config.region}"]}
    out = resolve_config_placeholders(doc, {"region": "eu-west-1"})
    assert out["arn"] == "arn:aws:s3:eu-west-1:x" and out["n"] == ["eu-west-1"]


def test_user_rules_beat_defaults(tmp_path):
    user = {"aws": {"rules": [{"match": {"service": "s3", "operation": "ListBuckets"},
                               "response": {"body": {"Buckets": [{"Name": "mine"}]}}}]}}
    (tmp_path / "user.json").write_text(json.dumps(user))
    resolver = ConfigLoader(user_config_path=str(tmp_path / "user.json")).load()
    resolution = resolver.resolve_aws("s3", "ListBuckets")
    assert resolution.tier is ResolutionTier.USER
    assert resolution.body == {"Buckets": [{"Name": "mine"}]}


def test_responses_folder_supports_streaming_file(tmp_path):
    folder = tmp_path / "responses"
    folder.mkdir()
    (folder / "streaming.json").write_text(json.dumps({
        "kafka": {"rules": [{"match": {"topic": "t"}, "response": {"consume": {"value": "v"}}}]},
    }))
    res, rule = ConfigLoader(responses_folder=str(folder)).load().resolve_kafka("t")
    assert res.tier is ResolutionTier.USER and rule["response"]["consume"]["value"] == "v"


def test_glob_matching():
    resolver = ConfigResolver({"aws": [{"match": {"service": "s3", "operation": "Get*"}, "_tier": "user",
                                        "response": {"body": {"ok": 1}}}]})
    assert resolver.resolve_aws("s3", "GetObject").body == {"ok": 1}
    assert resolver.resolve_aws("s3", "PutObject").tier is ResolutionTier.GENERIC


def test_fallback_config_validation():
    with pytest.raises(ValueError):
        FallbackConfig(mode="sometimes")
    cfg = FallbackConfig(mode="mock", provider_overrides={"aws": "error"})
    assert cfg.effective_mode("aws") == "error" and cfg.effective_mode("gcp") == "mock"


def test_custom_handler_lookup_order():
    exact, glob = object(), object()
    handlers = {("aws", "s3.GetObject"): exact, ("aws", "s3.*"): glob}
    assert find_custom_handler(handlers, "aws", ("GetObject", "s3.GetObject")) is exact
    assert find_custom_handler(handlers, "aws", ("PutObject", "s3.PutObject")) is glob
    assert find_custom_handler(handlers, "aws", ("Query", "dynamodb.Query")) is None


def test_call_flexibly():
    ctx = {"url": "u", "method": "GET"}
    assert call_flexibly(lambda: 1, ("a",), {}, ctx) == 1
    assert call_flexibly(lambda url: url, ("a",), {}, ctx) == "u"
    assert call_flexibly(lambda **kw: sorted(kw), (), {}, ctx) == ["method", "url"]
    assert call_flexibly(lambda a, b: a + b, ("x", "y"), {}, ctx) == "xy"
