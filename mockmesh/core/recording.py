"""Record real responses as rules; replay them later.

``mockmesh.initialize(record="tests/recordings/orders.json")``:

* rules already in the file are loaded as user rules – known requests are
  **replayed** without touching the network;
* every other HTTP (``http``, ``azure``, ``gcp`` REST) or AWS call that no
  handler or rule answers goes to the **real service**, and its response is
  appended to the file as a rule.

Delete the file (or a rule) to record it again. The file is an ordinary rules
document: commit it, edit it, or pass it as ``config_path`` to replay only.

Never written to disk: token / credential endpoints (Azure AD, IMDS, Google
OAuth and metadata, AWS STS / SSO …) and secret values (Key Vault secrets,
Secret Manager ``:access``, AWS ``GetSecretValue``, SSM ``GetParameter*``,
KMS ``Decrypt`` …). They still reach the real service while recording.
gRPC calls (Google ``*Client`` classes on gRPC) are not recorded; they are
emulated as usual.
"""
from __future__ import annotations

import base64
import datetime as _dt
import json
import os
import tempfile
import threading
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlsplit

from mockmesh.core.logger import get_logger

if TYPE_CHECKING:
    from mockmesh.core.call import Call

_log = get_logger("recording")

#: Providers whose real answers can be recorded.
RECORDABLE = frozenset({"http", "azure", "gcp", "aws"})

_AUTH_HOSTS = ("login.microsoftonline.com", "login.windows.net", "login.microsoft.com", "sts.windows.net",
               "169.254.169.254", "169.254.170.2", "oauth2.googleapis.com", "accounts.google.com",
               "metadata.google.internal", "iamcredentials.googleapis.com", "sts.googleapis.com")
_SECRET_AWS = {("secretsmanager", "GetSecretValue"), ("secretsmanager", "BatchGetSecretValue"),
               ("ssm", "GetParameter"), ("ssm", "GetParameters"), ("ssm", "GetParametersByPath"),
               ("kms", "Decrypt"), ("kms", "GenerateDataKey"), ("kms", "GenerateDataKeyPair"),
               ("cognito-identity", "GetCredentialsForIdentity"), ("cognito-identity", "GetOpenIdToken"),
               ("ecr", "GetAuthorizationToken"), ("codeartifact", "GetAuthorizationToken")}
_CREDENTIAL_SERVICES = {"sts", "sso", "sso-oidc"}
_DROP_HEADERS = {"set-cookie", "content-length", "transfer-encoding", "connection", "keep-alive",
                 "content-encoding", "date", "authorization", "proxy-authenticate", "www-authenticate",
                 "strict-transport-security", "alt-svc", "server", "via", "x-amz-id-2", "x-ms-request-id",
                 "x-ms-client-request-id", "x-goog-hash", "report-to", "nel"}


def glob_escape(text: str) -> str:
    """``text`` as a rule pattern that matches only itself."""
    return "".join(f"[{c}]" if c in "*?[" else c for c in text)


class Recording:
    """A rules file that real responses are appended to."""

    def __init__(self, path: "str | os.PathLike[str]") -> None:
        self.path = Path(path)
        self._lock = threading.Lock()
        self._doc = self._read()
        self._keys = {_rule_key(section, rule) for section, rules in self._sections() for rule in rules}
        #: Rules recorded by this run.
        self.recorded: List[Tuple[str, dict]] = []

    # -- what a call does ------------------------------------------------------

    def plan(self, call: "Call") -> Optional[str]:
        """``"record"`` – real service, response saved; ``"real"`` – real service, nothing
        saved (credentials, secrets); ``None`` – not recordable, emulated as usual."""
        if call.provider not in RECORDABLE or call.context.get("grpc_method"):
            return None
        if call.provider == "aws":
            service = str(call.fields.get("service", ""))
            if service in _CREDENTIAL_SERVICES or (service, call.operation) in _SECRET_AWS:
                return "real"
            return "record"
        url = str(call.fields.get("url", ""))
        host = (urlsplit(url).hostname or "").lower()
        path = urlsplit(url).path
        if host in _AUTH_HOSTS or "/oauth2/" in path or path.endswith("/token"):
            return "real"
        if host.endswith(".vault.azure.net") and ("/secrets" in path or "/certificates" in path):
            return "real"
        if host.startswith("secretmanager.") and path.endswith(":access"):
            return "real"
        return "record"

    def run(self, call: "Call", plan: str, original: Callable[..., Any], args: tuple, kwargs: dict) -> Any:
        """Call the real service (``original``) and, for ``"record"``, keep the answer."""
        from mockmesh.interceptors.transport import Passthrough

        result = original(*args, **kwargs)
        if plan != "record":
            return result
        if isinstance(result, Passthrough):  # HTTP: the transport makes the request and hands us the response
            return Passthrough(on_response=lambda status, headers, body: self._add_http(call, status, headers, body))
        if isinstance(result, tuple) and len(result) == 2 and hasattr(result[0], "status_code"):
            return self._add_aws(call, result)
        return result

    # -- rules -------------------------------------------------------------------

    def _add_http(self, call: "Call", status: int, headers: Dict[str, str], body: bytes) -> None:
        url, method = str(call.fields.get("url", "")), str(call.fields.get("method", "GET")).upper()
        kept = {k: v for k, v in headers.items()
                if k.lower() not in _DROP_HEADERS or (method == "HEAD" and k.lower() == "content-length")}
        response: Dict[str, Any] = {"status": status}
        if kept:
            response["headers"] = kept
        response.update(_http_body(body, kept))
        rule = {"description": f"recorded {method} {url.split('?', 1)[0]}",
                "match": {"url": glob_escape(url), "method": method}, "response": response}
        self._add(call.provider, rule)

    def _add_aws(self, call: "Call", result: Tuple[Any, dict]) -> Tuple[Any, dict]:
        from mockmesh.interceptors.aws.protocol import streaming_body

        http, parsed = result
        body: Dict[str, Any] = {}
        for key, value in list(parsed.items()):
            if key == "ResponseMetadata":
                continue
            if hasattr(value, "read"):  # a streaming payload (S3 GetObject Body): keep it readable for the caller
                data = value.read()
                parsed[key] = streaming_body(data)
                body[key] = base64.b64encode(data).decode()
            else:
                body[key] = _jsonable(value)
        service = str(call.fields.get("service", ""))
        match = {"service": service, "operation": call.operation}
        if call.target:
            match["target"] = glob_escape(call.target)
        rule = {"description": f"recorded {service}.{call.operation} {call.target}".rstrip(),
                "match": match, "response": {"status": int(getattr(http, "status_code", 200)), "body": body}}
        self._add("aws", rule)
        return http, parsed

    def _add(self, section: str, rule: dict) -> None:
        key = _rule_key(section, rule)
        with self._lock:
            if key in self._keys:  # keep the first answer – the one a replay gives
                return
            self._keys.add(key)
            self._doc.setdefault(section, {}).setdefault("rules", []).append(rule)
            self.recorded.append((section, rule))
            self._save()
        _log.info("Response recorded", extra={"mm_section": section, "mm_match": rule["match"],
                                               "mm_path": str(self.path)})

    # -- file --------------------------------------------------------------------

    def _read(self) -> Dict[str, Any]:
        if not self.path.exists():
            return {}
        with open(self.path, encoding="utf-8") as fh:
            doc = json.load(fh)
        return doc if isinstance(doc, dict) else {}

    def _sections(self) -> List[Tuple[str, List[dict]]]:
        return [(name, data.get("rules") or []) for name, data in self._doc.items()
                if not name.startswith("_") and isinstance(data, dict)]

    def _save(self) -> None:
        self._doc["_meta"] = {"recorded_by": "mockmesh",
                              "updated": _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=f".{self.path.name}.", suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump({"_meta": self._doc["_meta"], **{k: v for k, v in self._doc.items() if k != "_meta"}},
                      fh, indent=2, ensure_ascii=False)
            fh.write("\n")
        os.replace(tmp, self.path)


def _rule_key(section: str, rule: dict) -> Tuple[str, str]:
    return section, json.dumps(rule.get("match") or {}, sort_keys=True)


def _http_body(body: bytes, headers: Dict[str, str]) -> Dict[str, Any]:
    if not body:
        return {}
    ctype = next((v for k, v in headers.items() if k.lower() == "content-type"), "").lower()
    if "json" in ctype:
        try:
            return {"body": json.loads(body)}
        except ValueError:
            pass
    if ctype.startswith("text/") or any(t in ctype for t in ("json", "xml", "javascript", "x-www-form")):
        try:
            return {"body": body.decode("utf-8")}
        except UnicodeDecodeError:
            pass
    return {"body_base64": base64.b64encode(body).decode()}


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_jsonable(v) for v in value]
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode()  # blob members are base64 in rules
    if isinstance(value, (_dt.datetime, _dt.date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value
