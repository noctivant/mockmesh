import json

import pytest

import mockmesh
from mockmesh.__main__ import main as cli
from mockmesh.config.validation import validate_rules
from mockmesh.core.call import Call
from mockmesh.plugins.base import BasePlugin


def _write(tmp_path, document, name="rules.json"):
    path = tmp_path / name
    path.write_text(json.dumps(document))
    return str(path)


def test_typos_are_reported_together_with_suggestions(tmp_path):
    path = _write(tmp_path, {
        "htpp": {"rules": []},
        "http": {"rules": [
            {"macth": {"url": "*"}, "response": {"status": 200}},
            {"match": {"url": "*", "metod": "GET"}, "response": {"stauts": 200}},
            {"match": {"method": "FETCH"}, "response": {"status": 99}},
        ]},
    })
    with pytest.raises(mockmesh.ConfigError) as err:
        mockmesh.validate_config(path)
    problems = "\n".join(err.value.problems)
    assert "unknown section 'htpp' (did you mean 'http'?)" in problems
    assert "unknown key 'macth' (did you mean 'match'?)" in problems
    assert "missing 'match'" in problems
    assert "unknown field 'metod' (did you mean 'method'?)" in problems
    assert "unknown key 'stauts' (did you mean 'status'?)" in problems
    assert "'FETCH' is not an HTTP method" in problems
    assert "got 99" in problems
    assert isinstance(err.value, ValueError)  # easy to catch generically


def test_every_builtin_provider_accepts_its_match_fields():
    sections = {
        "http": [{"match": {"url": "https://a.example/*", "method": "get"}, "response": {"status": 200}}],
        "aws": [{"match": {"service": "s3", "operation": "GetObject"}, "response": {"body": {}}}],
        "azure": [{"match": {"service": "servicebus", "operation": "send", "entity": "orders"},
                   "response": {"body": None}}],
        "gcp": [{"match": {"url_contains": "pubsub", "service": "pubsub"}, "response": {"body": {}}}],
        "kafka": [{"match": {"topic": "orders", "operation": "consume", "group": "g"},
                   "consume_response": {"messages": []}}],
        "rabbitmq": [{"match": {"queue": "jobs", "exchange": ""}, "response": {"body": None}}],
        "sql": [{"match": {"statement": "SELECT *", "operation": "SELECT"}, "response": {"body": []}}],
        "mongodb": [{"match": {"collection": "users", "operation": "find"}, "response": {"body": []}}],
        "redis": [{"match": {"operation": "GET", "key": "flag:*", "db": 0}, "response": {"body": "on"}}],
    }
    assert validate_rules(sections) == []


def test_invalid_rules_stop_initialize_without_leaving_patches(tmp_path):
    import http.client

    original = http.client.HTTPConnection.request
    path = _write(tmp_path, {"http": {"rules": [{"match": {"metod": "GET"}, "response": {}}]}})
    with pytest.raises(mockmesh.ConfigError, match="metod"):
        mockmesh.initialize(config_path=path, persist=False)
    assert mockmesh.get_engine() is None
    assert http.client.HTTPConnection.request is original


def test_malformed_json_is_a_config_error(tmp_path):
    path = tmp_path / "rules.json"
    path.write_text('{"http": {"rules": [}')
    with pytest.raises(mockmesh.ConfigError):
        mockmesh.validate_config(str(path))


def test_cli_validate_exit_codes(tmp_path, capsys):
    good = _write(tmp_path, {"http": {"rules": [{"match": {"url": "*"}, "response": {"status": 204}}]}}, "good.json")
    bad = _write(tmp_path, {"http": {"rules": [{"macth": {}, "response": {}}]}}, "bad.json")

    assert cli(["validate", good]) == 0
    assert cli(["validate", good, bad]) == 1
    out = capsys.readouterr().out
    assert "✓" in out and "✗" in out and "did you mean 'match'" in out


class Billing(BasePlugin):
    """A third-party plugin: declares its rule fields and answers through the shared pipeline."""

    name = "billing"
    rule_fields = frozenset({"account"})

    def charge(self, account):
        call = Call(provider="billing", operation="charge", target=account, fields={"account": account})
        return self.intercept("charge", lambda: {"status": "charged"}, call=call,
                              from_rule=lambda rule: rule.body)


def test_third_party_plugin_rules_are_validated(tmp_path):
    path = _write(tmp_path, {"billing": {"rules": [{"match": {"acount": "x"}, "response": {"body": {}}}]}})
    mockmesh.register_plugin(Billing())
    with pytest.raises(mockmesh.ConfigError, match="did you mean 'account'"):
        mockmesh.initialize(config_path=path, persist=False)


def test_third_party_plugin_shares_rules_handlers_and_journal(tmp_path):
    path = _write(tmp_path, {"billing": {"rules": [
        {"match": {"account": "vip-*"}, "response": {"body": {"status": "waived"}}},
    ]}})
    plugin = Billing()
    mockmesh.register_plugin(plugin)
    engine = mockmesh.initialize(config_path=path, persist=False)

    assert plugin.charge("vip-1") == {"status": "waived"}
    assert plugin.charge("std-1") == {"status": "charged"}
    engine.register_handler("billing", "charge", lambda: {"status": "handled"})
    assert plugin.charge("std-2") == {"status": "handled"}

    assert [r.source for r in engine.calls.filter(provider="billing")] == ["rule", "emulator", "handler"]
