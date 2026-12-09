"""The universal HTTP layer: every client library reaches the same pipeline."""
import asyncio
import json
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
import requests

import mockmesh

URL = "https://api.example.com/users/7"


@pytest.fixture
def answered(mockmesh):
    seen = []

    @mockmesh.register_handler("http", "* https://api.example.com/*")
    def handler(method, url, json=None):
        seen.append((method, url, json))
        return 200, {"id": 7, "method": method}

    return seen


def test_requests(answered):
    assert requests.put(URL, json={"a": 1}).json() == {"id": 7, "method": "PUT"}
    assert answered == [("PUT", URL, {"a": 1})]


def test_urllib_request(answered):
    req = urllib.request.Request(URL, data=b'{"a": 2}', method="POST",
                                 headers={"Content-Type": "application/json"})
    assert json.load(urllib.request.urlopen(req)) == {"id": 7, "method": "POST"}
    assert answered == [("POST", URL, {"a": 2})]


def test_urllib3_directly(answered):
    urllib3 = pytest.importorskip("urllib3")
    response = urllib3.PoolManager().request("GET", URL)
    assert response.status == 200
    assert json.loads(response.data) == {"id": 7, "method": "GET"}


def test_httpx_sync(answered):
    httpx = pytest.importorskip("httpx")
    with httpx.Client() as client:
        assert client.delete(URL).json() == {"id": 7, "method": "DELETE"}


def test_httpx_async(answered):
    httpx = pytest.importorskip("httpx")

    async def main():
        async with httpx.AsyncClient() as client:
            return (await client.patch(URL, json={"b": 1})).json()

    assert asyncio.run(main()) == {"id": 7, "method": "PATCH"}
    assert answered == [("PATCH", URL, {"b": 1})]


def test_each_call_is_recorded_once(mockmesh):
    """botocore and urllib3 share sockets with http.client: no call may be seen twice."""
    import boto3

    requests.get(URL)
    boto3.client("s3", region_name="us-east-1").list_buckets()
    assert [(c.provider, c.operation) for c in mockmesh.calls] == [
        ("http", f"GET {URL}"), ("aws", "ListBuckets")]


# ---------------------------------------------------------------------------
# passthrough: a failing emulator falls back to the real service
# ---------------------------------------------------------------------------

@pytest.fixture
def real_server():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = b'{"real": true}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/thing"
    server.shutdown()


@pytest.mark.parametrize("client", ["requests", "urllib", "httpx", "urllib3"])
def test_passthrough_reaches_the_real_server(real_server, monkeypatch, client):
    engine = mockmesh.initialize(persist=False, fallback_mode="passthrough")
    http_plugin = next(p for p in engine.plugins if p.name == "http")

    def broken(request):
        raise RuntimeError("emulator failure")

    monkeypatch.setattr(http_plugin, "_emulate", broken)

    if client == "requests":
        body = requests.get(real_server).json()
    elif client == "urllib":
        body = json.load(urllib.request.urlopen(real_server))
    elif client == "httpx":
        httpx = pytest.importorskip("httpx")
        body = httpx.get(real_server).json()
    else:
        urllib3 = pytest.importorskip("urllib3")
        body = json.loads(urllib3.PoolManager().request("GET", real_server).data)

    assert body == {"real": True}
    assert engine.calls.last.source == "passthrough"
