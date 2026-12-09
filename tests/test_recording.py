"""Recording real responses as rules (``initialize(record=…)``) and replaying them.

The "real" services are a local HTTP server on 127.0.0.1 – no external network.
"""
import gzip
import json
import threading
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import mockmesh
from mockmesh.core.call import Call
from mockmesh.core.recording import Recording, glob_escape

_S3_OBJECT = b"a,b\n1,2\n"


class _RealService(BaseHTTPRequestHandler):
    hits: Counter = Counter()

    def log_message(self, *args):
        pass

    def _send(self, status, body=b"", ctype="application/json", extra=None):
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode()
        headers = {"Content-Type": ctype, "Set-Cookie": "session=do-not-record", **(extra or {})}
        if body and "gzip" in (self.headers.get("Accept-Encoding") or ""):
            body, headers["Content-Encoding"] = gzip.compress(body), "gzip"
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _route(self):
        type(self).hits[f"{self.command} {self.path}"] += 1
        length = int(self.headers.get("Content-Length") or 0)
        data = self.rfile.read(length) if length else b""
        if self.path.startswith("/api/users/1"):
            return self._send(200, {"id": 1, "name": "Ada"})
        if self.path == "/api/users":
            return self._send(201, {"created": json.loads(data)})
        if self.path == "/logo.png":
            return self._send(200, bytes(range(256)), "image/png")
        if self.path == "/oauth2/token":
            return self._send(200, {"access_token": "REAL-TOKEN"})
        if self.path in ("/sm", "/sm/"):  # Secrets Manager (JSON protocol)
            return self._send(200, {"Name": "db", "SecretString": "REAL-SECRET"}, "application/x-amz-json-1.1")
        if self.path == "/s3/reports/data.csv":
            return self._send(200, _S3_OBJECT, "text/csv",
                              {"ETag": '"etag-1"', "Last-Modified": "Wed, 01 May 2024 10:00:00 GMT"})
        if self.path.startswith("/s3/reports/"):
            return self._send(404, b"<Error><Code>NoSuchKey</Code><Message>The specified key does not exist."
                                   b"</Message></Error>", "application/xml")
        return self._send(404, {"error": "not found"})

    do_GET = do_POST = do_PUT = do_HEAD = _route


@pytest.fixture
def real_service():
    _RealService.hits = Counter()
    server = ThreadingHTTPServer(("127.0.0.1", 0), _RealService)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", _RealService.hits, server
    server.shutdown()


def _workload(base):
    requests = pytest.importorskip("requests")
    boto3 = pytest.importorskip("boto3")
    from botocore.config import Config

    s3 = boto3.client("s3", endpoint_url=f"{base}/s3", region_name="us-east-1",
                      aws_access_key_id="x", aws_secret_access_key="x",
                      config=Config(s3={"addressing_style": "path"}))
    obj = s3.get_object(Bucket="reports", Key="data.csv")
    with pytest.raises(s3.exceptions.NoSuchKey):
        s3.get_object(Bucket="reports", Key="missing.csv")
    created = requests.post(f"{base}/api/users", json={"name": "Bo"})
    return {
        "user": requests.get(f"{base}/api/users/1").json(),
        "created": (created.status_code, created.json()),
        "logo": requests.get(f"{base}/logo.png").content,
        "object": (obj["Body"].read(), obj["ContentType"], obj["ETag"], obj["LastModified"].isoformat()),
    }


def test_record_then_replay_offline(real_service, tmp_path):
    base, hits, server = real_service
    path = tmp_path / "recorded.json"

    engine = mockmesh.initialize(persist=False, record=path)
    recorded = _workload(base)
    assert {c.source for c in engine.calls} == {"recorded"}
    assert len(engine.recording.recorded) == 5
    mockmesh.shutdown()
    assert recorded["user"] == {"id": 1, "name": "Ada"} and recorded["logo"] == bytes(range(256))
    assert recorded["object"] == (_S3_OBJECT, "text/csv", '"etag-1"', "2024-05-01T10:00:00+00:00")

    doc = json.loads(path.read_text())
    assert sorted(k for k in doc if not k.startswith("_")) == ["aws", "http"]
    assert "do-not-record" not in path.read_text()  # Set-Cookie is dropped
    logo = next(r for r in doc["http"]["rules"] if r["match"]["url"].endswith("/logo.png"))
    assert "body_base64" in logo["response"]

    # Record mode again: everything is in the file now, so nothing reaches the network.
    before = sum(hits.values())
    engine = mockmesh.initialize(persist=False, record=path)
    assert _workload(base) == recorded
    assert {c.source for c in engine.calls} == {"rule"} and sum(hits.values()) == before
    mockmesh.shutdown()

    # Plain replay with the service gone.
    server.shutdown()
    mockmesh.initialize(persist=False, config_path=path)
    assert _workload(base) == recorded


def test_recording_never_writes_credentials_or_secrets(real_service, tmp_path):
    base, hits, _ = real_service
    requests = pytest.importorskip("requests")
    boto3 = pytest.importorskip("boto3")
    path = tmp_path / "recorded.json"

    engine = mockmesh.initialize(persist=False, record=path)
    assert requests.post(f"{base}/oauth2/token").json()["access_token"] == "REAL-TOKEN"
    secrets = boto3.client("secretsmanager", endpoint_url=f"{base}/sm", region_name="us-east-1",
                           aws_access_key_id="x", aws_secret_access_key="x")
    assert secrets.get_secret_value(SecretId="db")["SecretString"] == "REAL-SECRET"
    assert [c.source for c in engine.calls] == ["passthrough", "passthrough"]
    assert engine.recording.recorded == [] and not path.exists()
    assert hits["POST /oauth2/token"] == 1


def test_recording_plan_and_escaping(tmp_path):
    recording = Recording(tmp_path / "r.json")

    def plan(provider, **fields):
        context = {"grpc_method": "/google.pubsub.v1.Publisher/Publish"} if fields.pop("grpc", False) else {}
        return recording.plan(Call(provider=provider, operation=fields.pop("operation", "op"),
                                   fields=fields, context=context))

    assert plan("http", url="https://api.example.com/x", method="GET") == "record"
    assert plan("azure", url="https://login.microsoftonline.com/t/oauth2/v2.0/token", method="POST") == "real"
    assert plan("azure", url="https://v.vault.azure.net/secrets/db", method="GET") == "real"
    assert plan("gcp", url="https://secretmanager.googleapis.com/v1/projects/p/secrets/s/versions/1:access") == "real"
    assert plan("aws", service="sts", operation="AssumeRole") == "real"
    assert plan("aws", service="s3", operation="GetObject") == "record"
    assert plan("gcp", url="https://pubsub.googleapis.com/v1/x", grpc=True) is None
    assert plan("sql", operation="SELECT") is None
    assert glob_escape("https://x/a?b=[1]*") == "https://x/a[?]b=[[]1][*]"
