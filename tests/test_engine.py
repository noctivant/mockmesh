import warnings

import pytest
import requests

import mockmesh
from mockmesh.core.registry import PluginRegistry
from mockmesh.plugins.base import BasePlugin


def test_initialize_is_idempotent_and_shutdown_restores_patches():
    import http.client

    import httpx
    from botocore.endpoint import Endpoint
    from urllib3.connectionpool import HTTPConnectionPool

    original_make_request = Endpoint.make_request
    hooks = [(HTTPConnectionPool, "urlopen"), (httpx.HTTPTransport, "handle_request"),
             (httpx.AsyncHTTPTransport, "handle_async_request"), (http.client.HTTPConnection, "request"),
             (http.client.HTTPConnection, "getresponse")]
    originals = [getattr(cls, attr) for cls, attr in hooks]

    engine = mockmesh.initialize(persist=False)
    assert engine.is_active
    assert mockmesh.initialize(persist=False) is engine
    assert mockmesh.get_engine() is engine
    assert Endpoint.make_request is not original_make_request
    assert all(getattr(cls, attr) is not orig for (cls, attr), orig in zip(hooks, originals))

    mockmesh.shutdown()
    assert mockmesh.get_engine() is None
    assert Endpoint.make_request is original_make_request
    assert all(getattr(cls, attr) is orig for (cls, attr), orig in zip(hooks, originals))


def test_initialize_warns_only_when_arguments_change():
    mockmesh.initialize(persist=False)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        mockmesh.initialize(persist=False)
    with pytest.warns(RuntimeWarning):
        mockmesh.initialize(persist=False, fallback_mode="error")


def test_ephemeral_workspace_is_removed(tmp_path):
    with mockmesh.engine(persist=False) as engine:
        workspace = engine.workspace
        assert workspace.exists()
    assert not workspace.exists()


def test_persistent_workspace_survives_restart(tmp_path):
    import boto3

    store = tmp_path / "state"
    with mockmesh.engine(storage_path=str(store)):
        boto3.client("s3").put_object(Bucket="keep", Key="k", Body=b"v")
    with mockmesh.engine(storage_path=str(store)):
        assert boto3.client("s3").get_object(Bucket="keep", Key="k")["Body"].read() == b"v"



@pytest.mark.mockmesh(providers=["aws"])
def test_providers_marker_limits_patching(mockmesh):
    assert mockmesh.active_providers == ["aws"]


def test_reset_clears_state(mockmesh):
    import boto3

    s3 = boto3.client("s3")
    s3.put_object(Bucket="b", Key="k", Body=b"x")
    mockmesh.reset()
    assert s3.list_buckets()["Buckets"] == []


def test_register_handler_as_decorator_and_unregister(mockmesh):
    calls = []

    @mockmesh.register_handler("http", "GET https://api.example.com/*")
    def handler(url):
        calls.append(url)
        return 200, {"handled": True}

    assert requests.get("https://api.example.com/users").json() == {"handled": True}
    assert calls == ["https://api.example.com/users"]

    mockmesh.unregister_handler("http", "GET https://api.example.com/*")
    assert requests.get("https://api.example.com/users").json() != {"handled": True}


def test_handler_returning_none_falls_through(mockmesh):
    import boto3

    mockmesh.register_handler("aws", "s3.GetObject", lambda: None)
    s3 = boto3.client("s3")
    s3.put_object(Bucket="b", Key="k", Body=b"real")
    assert s3.get_object(Bucket="b", Key="k")["Body"].read() == b"real"


def test_failing_handler_raises_in_error_mode():
    mockmesh.initialize(persist=False, fallback_mode="error")

    def broken(**_):
        raise ValueError("boom")

    mockmesh.register_handler("http", "GET https://api.example.com/x", broken)
    with pytest.raises(mockmesh.InterceptError):
        requests.get("https://api.example.com/x")


def test_register_plugin_before_and_after_start():
    events = []

    class Recorder(BasePlugin):
        name = "recorder"

        def patch(self):
            events.append("patch")

        def unpatch(self):
            events.append("unpatch")

    mockmesh.register_plugin(Recorder())
    engine = mockmesh.initialize(persist=False)
    assert "recorder" in engine.active_providers
    mockmesh.shutdown()
    assert events == ["patch", "unpatch"]

    # a later engine does not inherit plugins from the previous one
    engine = mockmesh.initialize(persist=False)
    assert "recorder" not in engine.active_providers
    assert PluginRegistry.instance() is engine._registry


def test_detect_available_providers_lists_installed():
    providers = mockmesh.detect_available_providers()
    assert "http" in providers and "aws" in providers


def test_no_warnings_on_clean_lifecycle():
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with mockmesh.engine(persist=False):
            pass
