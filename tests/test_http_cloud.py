import io
import json
import urllib.error
import urllib.request

import pytest
import requests


@pytest.fixture
def rules_file(tmp_path):
    rules = {
        "http": {"rules": [
            {"match": {"url": "https://payments.example.com/v1/charge", "method": "POST"},
             "response": {"status": 201, "headers": {"X-Id": "ch_1"}, "body": {"id": "ch_1", "status": "ok"}}},
            {"match": {"url_contains": "example.org/missing"},
             "response": {"status": 404, "body": {"error": "not found"}}},
        ]},
        "gcp": {"rules": [
            {"match": {"url_contains": "pubsub.googleapis.com", "method": "POST"},
             "response": {"status": 200, "body": {"messageIds": ["custom-1"]}}},
        ]},
    }
    path = tmp_path / "rules.json"
    path.write_text(json.dumps(rules))
    return str(path)


def test_http_rules_from_config(rules_file):
    import mockmesh

    with mockmesh.engine(config_path=rules_file, persist=False):
        r = requests.post("https://payments.example.com/v1/charge", json={"amount": 5})
        assert r.status_code == 201
        assert r.headers["X-Id"] == "ch_1"
        assert r.json() == {"id": "ch_1", "status": "ok"}
        assert r.ok and r.reason

        assert requests.get("https://example.org/missing/thing").status_code == 404


def test_urllib_is_intercepted_and_raises_http_error(rules_file):
    import mockmesh

    with mockmesh.engine(config_path=rules_file, persist=False):
        req = urllib.request.Request("https://payments.example.com/v1/charge", data=b"{}", method="POST")
        with urllib.request.urlopen(req) as resp:
            assert resp.status == 201
            assert json.loads(resp.read()) == {"id": "ch_1", "status": "ok"}

        with pytest.raises(urllib.error.HTTPError) as err:
            urllib.request.urlopen("https://example.org/missing/x")
        assert err.value.code == 404


def test_unmatched_http_gets_generic_mock(mockmesh):
    r = requests.get("https://unknown.example.net/anything")
    assert r.status_code == 200
    assert r.json()  # generic mock body


def test_http_custom_handler_receives_request_context(mockmesh):
    seen = {}

    @mockmesh.register_handler("http", "POST https://api.example.com/*")
    def handler(method, url, json):
        seen.update(method=method, url=url, body=json)
        return 202, {"accepted": True}, {"X-Handler": "yes"}

    r = requests.post("https://api.example.com/jobs", json={"n": 1})
    assert (r.status_code, r.json(), r.headers["X-Handler"]) == (202, {"accepted": True}, "yes")
    assert seen == {"method": "POST", "url": "https://api.example.com/jobs", "body": {"n": 1}}


def test_gcp_storage_round_trip(mockmesh):
    base = "https://storage.googleapis.com"
    requests.post(f"{base}/storage/v1/b?project=p", json={"name": "bkt"})
    up = requests.post(f"{base}/upload/storage/v1/b/bkt/o?uploadType=media&name=data%2Fa.csv",
                       data=b"id,name\n1,Ada\n", headers={"Content-Type": "text/csv"})
    assert up.status_code in (200, 201)
    down = requests.get(f"{base}/storage/v1/b/bkt/o/data%2Fa.csv?alt=media")
    assert down.content == b"id,name\n1,Ada\n"
    names = [o["name"] for o in requests.get(f"{base}/storage/v1/b/bkt/o").json().get("items", [])]
    assert names == ["data/a.csv"]



def test_gcs_client_uploads_downloads_lists_and_copies(mockmesh):
    storage = pytest.importorskip("google.cloud.storage")
    client = storage.Client(project="demo")
    bucket = client.bucket("data")

    blob = bucket.blob("reports/q1.csv")
    blob.metadata = {"owner": "ops"}
    blob.upload_from_string(b"id,total\n1,10\n", content_type="text/csv")         # multipart upload
    assert blob.size == 14 and blob.crc32c and blob.md5_hash

    payload = bytes(range(256)) * 2400                                             # chunked resumable upload
    bucket.blob("big.bin", chunk_size=256 * 1024).upload_from_file(io.BytesIO(payload))
    assert bucket.blob("big.bin").download_as_bytes() == payload                  # client checks X-Goog-Hash

    fetched = bucket.get_blob("reports/q1.csv")
    assert (fetched.content_type, fetched.metadata) == ("text/csv", {"owner": "ops"})
    assert bucket.blob("reports/q1.csv").download_as_bytes(start=0, end=1) == b"id"

    listing = client.list_blobs("data", delimiter="/")
    assert [b.name for b in listing] == ["big.bin"] and listing.prefixes == {"reports/"}
    bucket.copy_blob(fetched, client.bucket("archive"), "q1.csv")
    assert client.bucket("archive").blob("q1.csv").download_as_text() == "id,total\n1,10\n"
    assert mockmesh.calls.filter(source="generic") == []

def test_gcp_user_rule_beats_builtin(rules_file):
    import mockmesh

    with mockmesh.engine(config_path=rules_file, persist=False):
        r = requests.post("https://pubsub.googleapis.com/v1/projects/p/topics/t:publish",
                          json={"messages": [{"data": "eA=="}]})
        assert r.json() == {"messageIds": ["custom-1"]}


def test_gcp_works_without_http_provider():
    import mockmesh

    with mockmesh.engine(persist=False, providers=["gcp"]):
        r = requests.get("https://secretmanager.googleapis.com/v1/projects/p/secrets")
        assert r.status_code == 200


def test_azure_blob_round_trip(mockmesh):
    azure_blob = pytest.importorskip("azure.storage.blob")
    conn = ("DefaultEndpointsProtocol=https;AccountName=mockaccount;"
            "AccountKey=bW9ja2tleQ==;EndpointSuffix=core.windows.net")
    container = azure_blob.BlobServiceClient.from_connection_string(conn).get_container_client("assets")
    container.get_blob_client("docs/a.txt").upload_blob(b"0123456789", overwrite=True)

    blob = container.get_blob_client("docs/a.txt")
    assert blob.download_blob().readall() == b"0123456789"
    assert blob.download_blob(offset=2, length=3).readall() == b"234"


def test_azure_keyvault_secrets(mockmesh):
    secrets = pytest.importorskip("azure.keyvault.secrets")
    from mockmesh.interceptors.azure.utils import MockAzureCredential

    client = secrets.SecretClient(vault_url="https://v.vault.azure.net/", credential=MockAzureCredential())
    client.set_secret("db-password", "s3cret")
    assert client.get_secret("db-password").value == "s3cret"


def test_gcp_pubsub_fan_out_ack_and_nack(mockmesh):
    import base64

    base = "https://pubsub.googleapis.com/v1/projects/p"
    requests.put(f"{base}/topics/orders", json={})
    for sub in ("billing", "shipping"):
        requests.put(f"{base}/subscriptions/{sub}", json={"topic": "projects/p/topics/orders"})
    data = [base64.b64encode(f"o{i}".encode()).decode() for i in range(2)]
    requests.post(f"{base}/topics/orders:publish", json={"messages": [{"data": d} for d in data]})

    def pull(sub):
        return requests.post(f"{base}/subscriptions/{sub}:pull", json={"maxMessages": 10}).json()["receivedMessages"]

    billing, shipping = pull("billing"), pull("shipping")
    assert [m["message"]["data"] for m in billing] == data      # every subscription gets every message
    assert [m["message"]["data"] for m in shipping] == data
    assert pull("billing") == []                                 # delivered once

    requests.post(f"{base}/subscriptions/billing:modifyAckDeadline",
                  json={"ackIds": [billing[0]["ackId"]], "ackDeadlineSeconds": 0})   # nack
    (again,) = pull("billing")
    assert again["message"]["data"] == data[0] and again["deliveryAttempt"] == 2

    requests.post(f"{base}/subscriptions/billing:acknowledge", json={"ackIds": [again["ackId"]]})
    requests.post(f"{base}/subscriptions/billing:modifyAckDeadline",
                  json={"ackIds": [again["ackId"]], "ackDeadlineSeconds": 0})
    assert pull("billing") == []                                 # acknowledged messages stay acked
