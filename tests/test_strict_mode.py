"""Strict mode: no made-up answers, real "not found" errors."""
import os

import pytest

from mockmesh import InterceptError, UnknownOperationError

STORAGE = ("DefaultEndpointsProtocol=https;AccountName=mockaccount;"
           "AccountKey=bW9ja2tleQ==;EndpointSuffix=core.windows.net")


@pytest.mark.mockmesh(strict=True)
def test_strict_aws_unknown_operations_and_missing_data(mockmesh):
    boto3 = pytest.importorskip("boto3")
    from botocore.exceptions import ClientError

    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="b")
    s3.put_object(Bucket="b", Key="k", Body=b"x")
    assert s3.get_object(Bucket="b", Key="k")["Body"].read() == b"x"
    with pytest.raises(s3.exceptions.NoSuchKey):
        s3.get_object(Bucket="b", Key="missing")
    with pytest.raises(ClientError) as head:
        s3.head_object(Bucket="b", Key="missing")
    assert head.value.response["Error"]["Code"] == "404"

    ssm = boto3.client("ssm", region_name="us-east-1")
    with pytest.raises(ssm.exceptions.ParameterNotFound):
        ssm.get_parameter(Name="/app/missing")
    secrets = boto3.client("secretsmanager", region_name="us-east-1")
    with pytest.raises(secrets.exceptions.ResourceNotFoundException):
        secrets.get_secret_value(SecretId="missing")
    sqs = boto3.client("sqs", region_name="us-east-1")
    with pytest.raises(sqs.exceptions.QueueDoesNotExist):
        sqs.get_queue_url(QueueName="missing")

    # a built-in default is still a known answer …
    assert boto3.client("sts", region_name="us-east-1").get_caller_identity()["Account"]
    # … but nothing knows Glue's GetJob
    with pytest.raises(UnknownOperationError) as unknown:
        boto3.client("glue", region_name="us-east-1").get_job(JobName="nightly")
    assert (unknown.value.provider, unknown.value.operation) == ("aws", "GetJob")
    assert mockmesh.calls.filter(operation="GetJob")[0].source == "generic"


@pytest.mark.mockmesh(strict=True)
def test_strict_http_needs_a_handler_or_rule(mockmesh):
    requests = pytest.importorskip("requests")
    mockmesh.register_handler("http", "GET https://api.example.com/users", lambda: [{"id": 1}])
    mockmesh.register_handler("http", "GET https://api.example.com/broken", lambda: 1 / 0)

    assert requests.get("https://api.example.com/users").json() == [{"id": 1}]
    with pytest.raises(UnknownOperationError):
        requests.get("https://api.example.com/v1/users")  # the built-in example rules don't count
    with pytest.raises(InterceptError):  # a failing handler is not silently replaced
        requests.get("https://api.example.com/broken")


@pytest.mark.mockmesh(strict=True)
def test_strict_gcp_storage_and_secret_manager(mockmesh):
    storage = pytest.importorskip("google.cloud.storage")
    secretmanager = pytest.importorskip("google.cloud.secretmanager")
    from google.api_core import exceptions
    from google.auth.credentials import AnonymousCredentials

    bucket = storage.Client(project="p", credentials=AnonymousCredentials()).bucket("b")
    assert bucket.blob("missing").exists() is False
    with pytest.raises(exceptions.NotFound):
        bucket.blob("missing").download_as_bytes()
    bucket.blob("a.txt").upload_from_string(b"hi")
    assert bucket.blob("a.txt").exists() and bucket.blob("a.txt").download_as_bytes() == b"hi"

    client = secretmanager.SecretManagerServiceClient()
    with pytest.raises(exceptions.NotFound):
        client.access_secret_version(name="projects/p/secrets/none/versions/latest")
    client.create_secret(parent="projects/p", secret_id="s", secret={"replication": {"automatic": {}}})
    with pytest.raises(exceptions.AlreadyExists):
        client.create_secret(parent="projects/p", secret_id="s", secret={"replication": {"automatic": {}}})
    with pytest.raises(exceptions.NotFound):  # no versions yet
        client.access_secret_version(name="projects/p/secrets/s/versions/latest")


@pytest.mark.mockmesh(strict=True)
def test_strict_azure_and_sql(mockmesh, monkeypatch):
    blob = pytest.importorskip("azure.storage.blob")
    from azure.core.exceptions import ResourceNotFoundError
    pymysql = pytest.importorskip("pymysql")
    for key in list(os.environ):
        if key.startswith(("AZURE_", "IDENTITY_", "MSI_")):
            monkeypatch.delenv(key)

    container = blob.BlobServiceClient.from_connection_string(STORAGE).get_container_client("c")
    with pytest.raises(ResourceNotFoundError):
        container.download_blob("missing").readall()

    cursor = pymysql.connect(database="shop").cursor()
    with pytest.raises(pymysql.err.ProgrammingError):
        cursor.execute("SELECT * FROM no_such_table")


@pytest.mark.mockmesh(strict=["aws"])
def test_strict_can_be_limited_to_providers(mockmesh):
    boto3 = pytest.importorskip("boto3")
    requests = pytest.importorskip("requests")
    with pytest.raises(UnknownOperationError):
        boto3.client("glue", region_name="us-east-1").get_job(JobName="nightly")
    assert requests.get("https://api.example.com/anything").json()["mocked"] is True


def test_lenient_mode_is_unchanged(mockmesh):
    boto3 = pytest.importorskip("boto3")
    s3 = boto3.client("s3", region_name="us-east-1")
    assert s3.get_object(Bucket="b", Key="missing")["ResponseMetadata"]["HTTPStatusCode"] == 200
    assert boto3.client("glue", region_name="us-east-1").get_job(JobName="j")["ResponseMetadata"]
    assert {c.source for c in mockmesh.calls} >= {"generic"}
