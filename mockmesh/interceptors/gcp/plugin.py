from __future__ import annotations

import logging
import os
import re
from typing import TYPE_CHECKING, Any, Optional, Tuple
from urllib.parse import parse_qs, unquote, urlparse

from mockmesh.config.loader import DEFAULTS_DIR, load_json
from mockmesh.config.validation import MATCH_FIELDS
from mockmesh.core.call import Headers, Reply, annotate
from mockmesh.core.logger import get_logger
from mockmesh.interceptors.common import cloud_provider_for_url, decode_json
from mockmesh.interceptors.gcp.firestore import handle_firestore
from mockmesh.interceptors.gcp.pubsub import handle_pubsub
from mockmesh.interceptors.gcp.secretmanager import handle_secret_manager
from mockmesh.interceptors.gcp.storage import (
    _RAW_KEY,
    UploadSessions,
    handle_gcs,
    handle_gcs_bucket,
    handle_gcs_upload,
)
from mockmesh.interceptors.http import http_call, reply_from_rule
from mockmesh.interceptors.transport import PASSTHROUGH, HttpRequest, transport
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine

_log = get_logger("interceptors.gcp")

def _install_credentials_fallback(plugin: "GcpInterceptor") -> None:
    """Without Application Default Credentials, clients get anonymous ones instead of failing."""
    try:
        import google.auth
        from google.auth import exceptions
    except ImportError:
        return
    real_default = google.auth.default

    auth_log = logging.getLogger("google.auth._default")

    def default(*args: Any, **kwargs: Any) -> Tuple[Any, Optional[str]]:
        # google-auth warns "Authentication failed using Compute Engine …" right before it
        # gives up – misleading here, since MockMesh then supplies credentials.
        auth_log.addFilter(_drop_gce_warning)
        try:
            return real_default(*args, **kwargs)
        except exceptions.DefaultCredentialsError:
            from google.auth.credentials import AnonymousCredentials

            project = os.environ.get("GOOGLE_CLOUD_PROJECT") or os.environ.get("GCLOUD_PROJECT") or "mock-project"
            _log.debug("No Application Default Credentials – using anonymous Google credentials",
                       extra={"mm_project": project})
            return AnonymousCredentials(), project
        finally:
            auth_log.removeFilter(_drop_gce_warning)

    plugin._patches.patch(google.auth, "default", default)


def _drop_gce_warning(record: logging.LogRecord) -> bool:
    return "Compute Engine" not in record.getMessage()


def _is_gcp_url(url: str) -> bool:
    return cloud_provider_for_url(url) == "gcp"


def _is_auth_url(url: str, defaults: dict) -> bool:
    auth_hosts = defaults.get("_config", {}).get("auth", {}).get("hosts", [])
    return any(h in url for h in auth_hosts)


def _is_auth_url_static(url: str) -> bool:
    _AUTH_MARKERS = ("oauth2.googleapis.com", "accounts.google.com",
                     "metadata.google.internal", "iamcredentials.googleapis.com")
    return any(m in url for m in _AUTH_MARKERS)


def _is_metadata_url(url: str) -> bool:
    return "metadata.google.internal" in url or "169.254.169.254" in url


_METADATA_HOSTS = ("metadata.google.internal", "169.254.169.254")


def _is_gce_metadata_request(request: HttpRequest) -> bool:
    """google-auth probing the GCE metadata server (AWS/Azure use the same IP without this header)."""
    return request.host.split(":")[0] in _METADATA_HOSTS and \
        str(request.headers.get("Metadata-Flavor", "")).lower() == "google"


def _mock_auth_response(url: str, defaults: dict) -> dict:
    auth = defaults.get("_config", {}).get("auth", {})
    if _is_metadata_url(url):
        token_paths = auth.get("token_paths", [])
        if any(p in url for p in token_paths):
            return auth.get("token", {})
        if "project" in url:
            return auth.get("project_info", {})
        return auth.get("instance_info", {})
    return auth.get("token", {})


def _secret_operation(has_secret: bool, versions: bool, version: str, verb: str, method: str) -> str:
    """Secret Manager REST path -> operation (``access``, ``disable``, ``listVersions`` …)."""
    if verb:
        return verb  # addVersion, access, disable, enable, destroy, getIamPolicy …
    if version:
        return "getVersion"
    if versions:
        return "listVersions"
    if has_secret:
        return {"PATCH": "update", "DELETE": "delete"}.get(method, "get")
    return "create" if method == "POST" else "list"


def _parse_gcp_url(url: str, method: str = "GET") -> dict:
    out: dict = {
        "svc": "other", "project": "mock-project",
        "resource": "", "name": "", "sub_op": "",
    }

    if _is_auth_url_static(url) or _is_metadata_url(url):
        out["svc"] = "auth"
        return out

    parsed_url = urlparse(url)
    qs         = parse_qs(parsed_url.query)
    path       = parsed_url.path

    if "storage.googleapis.com" in url:
        out["svc"]      = "storage"
        out["resource"] = "objects"

        out["upload"] = path.startswith("/upload/")
        m_obj = re.search(r"/b/([^/?]+)/o(?:/([^?]*))?", path)
        if m_obj:
            out["name"]    = unquote(m_obj.group(1) or "")
            raw_obj        = m_obj.group(2) or ""
            for marker, op in (("/rewriteTo/b/", "rewrite"), ("/copyTo/b/", "copy")):
                if marker in raw_obj:  # names are %-encoded, so the marker is unambiguous
                    raw_obj, _, dest = raw_obj.partition(marker)
                    dest_bucket, _, dest_name = dest.partition("/o/")
                    out["copy"] = {"op": op, "bucket": unquote(dest_bucket), "name": unquote(dest_name)}
            if raw_obj.endswith("/compose"):
                raw_obj = raw_obj[: -len("/compose")]
                out["copy"] = {"op": "compose"}
            if not raw_obj and not out["upload"]:
                raw_obj = (qs.get("name") or [""])[0]
            out["sub_op"]  = unquote(raw_obj)
        else:
            m_b = re.search(r"/b/([^/?]+)", path)
            if m_b:
                out["name"]     = m_b.group(1) or ""
                out["resource"] = "buckets"
            else:
                out["resource"] = "buckets"
        return out

    if "pubsub.googleapis.com" in url:
        out["svc"] = "pubsub"
        m = re.search(r"/projects/([^/]+)/(topics|subscriptions)/([^/:?]*)", path)
        if m:
            out["project"]  = m.group(1)
            out["resource"] = m.group(2)
            out["name"]     = m.group(3)
        if ":" in path:
            out["sub_op"] = path.rsplit(":", 1)[-1].split("?")[0]
        elif not m:
            m2 = re.search(r"/projects/([^/]+)/(topics|subscriptions)$", path)
            if m2:
                out["project"]  = m2.group(1)
                out["resource"] = m2.group(2)
                out["sub_op"]   = "list"
        return out

    if "secretmanager.googleapis.com" in url:
        out["svc"] = "secretmanager"
        out["version"] = ""
        m = re.search(r"/projects/([^/]+)(?:/locations/[^/]+)?/secrets(?:/([^/:]+))?(/versions)?"
                      r"(?:/([^/:]+))?(?::([A-Za-z]+))?/?$", path)
        if m:
            out["project"] = m.group(1)
            out["name"]    = m.group(2) or ""
            out["version"] = m.group(4) or ""
            out["sub_op"]  = _secret_operation(bool(m.group(2)), bool(m.group(3)), m.group(4) or "",
                                               m.group(5) or "", method)
        return out

    if "firestore.googleapis.com" in url:
        out["svc"] = "firestore"
        m = re.search(
            r"/projects/([^/]+)/databases/([^/]+)/documents/([^/:?]+)(?:/([^?:]*))?" , path
        )
        if m:
            out["project"]  = m.group(1)
            out["resource"] = m.group(2)
            out["name"]     = m.group(3)
            out["sub_op"]   = m.group(4) or ""
        if ":" in path:
            out["sub_op"] = path.rsplit(":", 1)[-1].split("?")[0]
        return out

    if "container.googleapis.com" in url:
        out["svc"] = "gke"
        m = re.search(r"/projects/([^/]+)", path)
        if m:
            out["project"] = m.group(1)
        return out

    if "run.googleapis.com" in url or "run.cloud.google.com" in url:
        out["svc"] = "cloudrun"
        m = re.search(r"/projects/([^/]+)", path)
        if m:
            out["project"] = m.group(1)
        return out

    if "bigquery.googleapis.com" in url:
        out["svc"] = "bigquery"
        m = re.search(r"/projects/([^/]+)", path)
        if m:
            out["project"] = m.group(1)
        return out

    return out


def _default_gcp_body(parsed: dict, method: str, defaults: dict) -> Optional[dict]:
    svc     = parsed["svc"]
    svc_map = defaults.get(svc, {})
    resource = parsed.get("resource", "")
    name     = parsed.get("name", "")

    for key in (
        f"{resource}_{method.lower()}",
        f"{method.lower()}",
        "get",
    ):
        if key in svc_map:
            resp = dict(svc_map[key])
            if name and "name" in resp:
                resp["name"] = name
            return resp

    return None


def _operation_name(parsed: dict, method: str, url: str) -> str:
    """Operation name used to match ``gcp`` rules (``{"service": ..., "operation": ...}``)."""
    svc, resource, name, sub_op = parsed["svc"], parsed["resource"], parsed["name"], parsed["sub_op"]
    if svc == "storage":
        if parsed.get("copy"):
            return parsed["copy"]["op"]
        if resource == "buckets":
            if method == "GET":
                return "buckets_get" if name else "buckets_list"
            return {"POST": "buckets_insert", "DELETE": "buckets_delete"}.get(method, "buckets_get")
        if method == "GET":
            return "get" if sub_op else "list"
        return {"POST": "insert", "PUT": "insert", "DELETE": "delete"}.get(method, "get")
    if sub_op and not sub_op.isdigit() and svc != "firestore":
        return sub_op
    if svc == "firestore":
        if sub_op in ("runQuery", "batchWrite", "beginTransaction", "commit", "rollback"):
            return sub_op
        return {"GET": "getDocument" if sub_op else "listDocuments", "POST": "createDocument",
                "PATCH": "updateDocument", "DELETE": "deleteDocument"}.get(method, "getDocument")
    if method == "GET":
        return "get" if name else "list"
    return {"POST": "create", "PUT": "create", "PATCH": "update", "DELETE": "delete"}.get(method, "get")


class GcpInterceptor(BasePlugin):
    """Answers Google Cloud REST calls, whichever HTTP client library sends them.

    Covers Cloud Storage, Pub/Sub, Secret Manager and Firestore (stateful),
    plus auth/metadata endpoints and default bodies for BigQuery, Spanner,
    GKE and Cloud Run. Requires no other provider to be enabled.
    """

    name = "gcp"
    rule_fields = MATCH_FIELDS["gcp"]

    def __init__(self, response_engine: Optional["ResponseEngine"] = None) -> None:
        super().__init__(response_engine)
        self.defaults = load_json(DEFAULTS_DIR / "gcp.json", "map")
        self._uploads = UploadSessions()  # resumable Cloud Storage uploads in progress

    def reset(self) -> None:
        self._uploads.clear()

    @property
    def _defaults(self) -> dict:  # backwards compatibility
        return self.defaults

    def patch(self) -> None:
        # The metadata probe is answered without "Metadata-Flavor: Google", so google-auth
        # immediately knows it is not on GCE instead of waiting for network timeouts.
        transport.add_route("gcp", lambda req: _is_gcp_url(req.url) or _is_gce_metadata_request(req), self.handle)
        _install_credentials_fallback(self)
        try:
            from mockmesh.interceptors.gcp import grpc_channel
        except ImportError:  # grpcio not installed – HTTP clients only
            grpc_enabled = False
        else:
            grpc_enabled = grpc_channel.install(self)  # gRPC clients (Pub/Sub, Secret Manager …)
        _log.info("GCP interceptor activated", extra={"mm_grpc": grpc_enabled})

    def unpatch(self) -> None:
        transport.remove_route("gcp")

    def handle(self, request: HttpRequest, *, grpc_method: Optional[str] = None,
               record_when: Optional[Any] = None) -> Any:
        """Answer a Google API request – HTTP, or a gRPC call transcoded to its REST form."""
        url, method = request.url, request.method
        parsed = _parse_gcp_url(url, method)
        operation = _operation_name(parsed, method, url)
        aliases: tuple = (f"{method} {url}",)
        context: dict = {"service": parsed["svc"], "operation": operation}
        if grpc_method:  # "/google.pubsub.v1.Publisher/CreateTopic"
            path = grpc_method.strip("/")
            aliases = (path, path.replace("/", "."), *aliases)
            context["grpc_method"] = grpc_method
        call = http_call(
            "gcp", request,
            operation=f"{parsed['svc']}.{operation}", service=parsed["svc"],
            fields={"service": parsed["svc"], "operation": operation},
            aliases=aliases, context=context,
        )
        return self.intercept(
            call.operation, self._handle_request, request, url, method,
            call=call,
            original=lambda: PASSTHROUGH,
            generic=Reply(200, {}, {"mocked": True, "service": "gcp"}),
            adapt=Reply.coerce,
            from_rule=reply_from_rule,
            rule_also=("http",),
            record_when=record_when,
        )

    def _handle_request(self, request: Any, url: str, method: str) -> Reply:
        if _is_auth_url(url, self.defaults) or _is_metadata_url(url):
            annotate(source="auth")
            return Reply(200, {}, _mock_auth_response(url, self.defaults))

        raw_body = getattr(request, "body", b"") or b""
        body_data = decode_json(raw_body)
        parsed = _parse_gcp_url(url, method)
        headers = Headers(getattr(request, "headers", None) or {})

        result: Optional[Any] = None
        if self.storage_ready:
            result = self._dispatch_storage(parsed, method, raw_body, body_data, url, headers)
        annotate(source="state" if result is not None else "default")
        if isinstance(result, Reply):
            return result
        if result is None and parsed["svc"] == "storage" and "alt=media" in url:
            return Reply(200, {"Content-Type": "application/octet-stream"}, b"")  # like S3: an empty object
        if result is None:
            result = _default_gcp_body(parsed, method, self.defaults)
            if result is None:  # nothing known about this request: a made-up answer
                annotate(source="generic")
                result = {"mocked": True, "service": parsed["svc"]}

        if isinstance(result, dict) and _RAW_KEY in result:
            ctype = result.get("_content_type", "application/octet-stream")
            return Reply(200, {"Content-Type": ctype}, result[_RAW_KEY])

        status = 204 if (isinstance(result, dict) and not result and method == "DELETE") else 200
        return Reply(status, {"Content-Type": "application/json"}, result)

    def _dispatch_storage(
        self,
        parsed: dict,
        method: str,
        raw_body: bytes,
        body_data: dict,
        url: str,
        headers: Optional[Headers] = None,
    ) -> Optional[Any]:
        sm  = self.storage
        headers = headers if headers is not None else Headers()
        svc = parsed["svc"]
        tpl = self._defaults.get(svc, {})

        if svc == "storage":
            bucket      = parsed["name"]
            object_name = parsed["sub_op"]
            if not bucket and parsed["resource"] == "buckets" and method == "POST":
                bucket = body_data.get("name", "") if isinstance(body_data, dict) else ""  # buckets.insert
            if not bucket:
                return None
            if parsed.get("upload"):
                return handle_gcs_upload(sm, self._uploads, bucket, method, url, headers, raw_body, tpl)
            if parsed["resource"] == "objects":
                return handle_gcs(sm, bucket, object_name, method, raw_body, tpl, url,
                                  headers=headers, copy=parsed.get("copy"), strict=self.strict)
            return handle_gcs_bucket(sm, bucket, method, tpl)

        if svc == "pubsub":
            resource = parsed["resource"]
            name     = parsed["name"]
            sub_op   = parsed["sub_op"]
            op_map = {"PUT": "create", "DELETE": "delete", "GET": "get"}
            if sub_op in ("publish", "pull", "acknowledge", "modifyAckDeadline", "list"):
                operation = sub_op
            elif not name and method == "GET":
                operation = "list"
            else:
                operation = op_map.get(method, "create" if method == "POST" else "get")
            body_data["_name"] = name
            return handle_pubsub(sm, parsed["project"], resource, operation, body_data, tpl)

        if svc == "secretmanager":
            secret_id = parsed["name"]
            operation = parsed["sub_op"] or "get"
            if not secret_id:
                qs        = parse_qs(urlparse(url).query)
                secret_id = (qs.get("secretId") or [""])[0]
            if not secret_id and operation == "list":
                return handle_secret_manager(sm, parsed["project"], "", "list", body_data, tpl)
            return handle_secret_manager(
                sm, parsed["project"], secret_id or "default-secret",
                operation, body_data, tpl, version=parsed.get("version", ""), strict=self.strict,
            )

        if svc == "firestore":
            database   = parsed["resource"] or "(default)"
            collection = parsed["name"]
            doc_id     = parsed["sub_op"]
            sub_op     = parsed["sub_op"]
            if sub_op in ("runQuery",):
                operation = "runQuery"
            elif sub_op == "batchWrite" or "batchWrite" in url:
                operation = "batchWrite"
            else:
                op_map = {
                    "GET":    "getDocument"    if doc_id else "listDocuments",
                    "POST":   "createDocument",
                    "PATCH":  "updateDocument",
                    "DELETE": "deleteDocument",
                }
                operation = op_map.get(method, "getDocument")
            return handle_firestore(
                sm, parsed["project"], database, collection, doc_id,
                operation, body_data, tpl
            )

        return None


