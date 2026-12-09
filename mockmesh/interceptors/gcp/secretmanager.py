from __future__ import annotations

import base64
import binascii
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Optional, Union

from mockmesh.core.call import Reply

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_COLLECTION = "gcp_secrets"


def _crc32c_table() -> list:
    table = []
    for n in range(256):
        crc = n
        for _ in range(8):
            crc = (crc >> 1) ^ 0x82F63B78 if crc & 1 else crc >> 1
        table.append(crc)
    return table


_CRC32C_TABLE = _crc32c_table()


def crc32c(data: bytes) -> int:
    """CRC32C (Castagnoli) – what Secret Manager returns as ``payload.dataCrc32c``."""
    crc = 0xFFFFFFFF
    for byte in data:
        crc = _CRC32C_TABLE[(crc ^ byte) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


def _payload(data_b64: str) -> dict:
    try:
        raw = base64.b64decode(data_b64 or "")
    except (binascii.Error, ValueError):
        raw = str(data_b64).encode()
    return {"data": data_b64, "dataCrc32c": str(crc32c(raw))}


def _now() -> str:
    stamp = datetime.now(timezone.utc)
    return stamp.strftime("%Y-%m-%dT%H:%M:%S.") + f"{stamp.microsecond:06d}Z"


def _pick_version(versions: dict, version: str) -> Optional[dict]:
    """``latest`` is the most recently added version, whatever its state (as in Secret Manager)."""
    if not versions:
        return None
    if version and version != "latest":
        return versions.get(version)
    return versions[max(versions.keys(), key=int)]


def _public(version: dict) -> dict:
    """A SecretVersion resource without the stored payload."""
    return {k: v for k, v in version.items() if k != "data"}


def _failed_precondition(message: str) -> Reply:
    return Reply(400, {"Content-Type": "application/json"},
                 {"error": {"code": 400, "message": message, "status": "FAILED_PRECONDITION"}})


def _error(code: int, status: str, message: str) -> Reply:
    return Reply(code, {"Content-Type": "application/json"},
                 {"error": {"code": code, "message": message, "status": status}})


def handle_secret_manager(
    sm: "StorageManager",
    project: str,
    secret_id: str,
    operation: str,
    body: dict,
    tpl: dict,
    version: str = "",
    strict: bool = False,
) -> Optional[Union[dict, Reply]]:
    """Secrets and versions; version states ENABLED / DISABLED / DESTROYED are enforced on access.

    Missing secrets and versions get default answers, or – when ``strict`` –
    ``NOT_FOUND`` (and creating an existing secret ``ALREADY_EXISTS``), as the service does.
    """
    full_name = f"projects/{project}/secrets/{secret_id}"
    body = body if isinstance(body, dict) else {}
    operation = _LEGACY_NAMES.get(operation, operation)
    if strict and operation != "list":
        exists = sm.nosql.get(_COLLECTION, secret_id) is not None
        if operation == "create" and exists:
            return _error(409, "ALREADY_EXISTS", f"Secret [{full_name}] already exists.")
        if operation != "create" and not exists:
            return _error(404, "NOT_FOUND", f"Secret [{full_name}] not found or has no versions.")

    # ── Secret CRUD ───────────────────────────────────────────────────
    if operation == "create":
        secret = sm.nosql.get(_COLLECTION, secret_id)
        if secret is None:  # creating an existing secret keeps its versions
            secret = {"name": full_name, "replication": body.get("replication", {"automatic": {}}),
                      "createTime": _now(), "versions": {}}
            for key in ("labels", "annotations", "topics", "expireTime", "ttl", "rotation", "versionAliases"):
                if key in body:
                    secret[key] = body[key]
            sm.nosql.put(_COLLECTION, secret_id, secret)
        resp = dict(tpl.get("projects_secrets_create", {}))
        resp.update(_secret_resource(secret, full_name))
        return resp

    if operation in ("get", "update"):
        item = sm.nosql.get(_COLLECTION, secret_id)
        if operation == "update" and item is not None:
            for key, value in body.items():
                if key not in ("name", "versions", "createTime", "replication"):
                    item[key] = value
            sm.nosql.put(_COLLECTION, secret_id, item)
        resp = dict(tpl.get("projects_secrets_get", {}))
        resp["name"] = full_name
        if item:
            resp.update(_secret_resource(item, full_name))
        return resp

    if operation == "delete":
        sm.nosql.delete(_COLLECTION, secret_id)
        return {}

    if operation == "list":
        items = sm.nosql.list(_COLLECTION)
        resp  = dict(tpl.get("projects_secrets_list", {"secrets": [], "totalSize": 0}))
        resp["secrets"] = [_secret_resource(r["value"], r["value"].get("name", r["key"])) for r in items]
        resp["totalSize"] = len(resp["secrets"])
        return resp

    # ── Version operations ────────────────────────────────────────────
    if operation == "addVersion":
        secret = sm.nosql.get(_COLLECTION, secret_id) or {
            "name": full_name, "replication": {"automatic": {}}, "createTime": _now(), "versions": {}
        }
        versions = secret.get("versions", {})
        ver_num  = str(max((int(v) for v in versions), default=0) + 1)
        versions[ver_num] = {
            "name":       f"{full_name}/versions/{ver_num}",
            "state":      "ENABLED",
            "createTime": _now(),
            "data":       body.get("payload", {}).get("data", ""),
        }
        secret["versions"] = versions
        sm.nosql.put(_COLLECTION, secret_id, secret)
        resp = dict(tpl.get("projects_secrets_versions_add", {}))
        resp.update(_public(versions[ver_num]))
        return resp

    if operation in ("accessVersion", "access", "getLatestVersion"):
        secret   = sm.nosql.get(_COLLECTION, secret_id) or {}
        chosen   = _pick_version(secret.get("versions", {}), version)
        if chosen:
            if chosen.get("state", "ENABLED") != "ENABLED":
                return _failed_precondition(f"Secret Version [{chosen['name']}] is in {chosen['state']} state.")
            resp   = dict(tpl.get("projects_secrets_versions_access", {}))
            resp["name"]    = chosen["name"]
            resp["payload"] = _payload(chosen.get("data", ""))
            return resp
        if strict:
            return _error(404, "NOT_FOUND", f"Secret Version [{full_name}/versions/{version or 'latest'}] not found.")
        return dict(tpl.get("projects_secrets_versions_access", {}))

    if operation == "getVersion":
        secret = sm.nosql.get(_COLLECTION, secret_id) or {}
        chosen = _pick_version(secret.get("versions", {}), version)
        if strict and not chosen:
            return _error(404, "NOT_FOUND", f"Secret Version [{full_name}/versions/{version}] not found.")
        resp = dict(tpl.get("projects_secrets_versions_get", {}))
        resp["name"] = f"{full_name}/versions/{version if version.isdigit() else 1}"
        if chosen:
            resp.update(_public(chosen))
        return resp

    if operation == "listVersions":
        secret   = sm.nosql.get(_COLLECTION, secret_id) or {}
        versions = secret.get("versions", {})
        resp     = dict(tpl.get("projects_secrets_versions_list", {"versions": [], "totalSize": 0}))
        resp["versions"]  = [_public(versions[k]) for k in sorted(versions, key=int, reverse=True)]
        resp["totalSize"] = len(resp["versions"])
        return resp

    if operation in ("disable", "enable", "destroy"):
        secret = sm.nosql.get(_COLLECTION, secret_id)
        versions = (secret or {}).get("versions", {})
        key = version if version in versions else (
            max(versions, key=int) if version == "latest" and versions else "")
        if not key and strict:
            return _error(404, "NOT_FOUND", f"Secret Version [{full_name}/versions/{version}] not found.")
        if not key:
            resp = dict(tpl.get(f"projects_secrets_versions_{operation}", {}))
            resp["name"] = f"{full_name}/versions/{version}"
            return resp
        chosen = versions[key]
        if chosen.get("state") == "DESTROYED":
            return _failed_precondition(f"Secret Version [{chosen['name']}] is in DESTROYED state.")
        chosen["state"] = {"disable": "DISABLED", "enable": "ENABLED", "destroy": "DESTROYED"}[operation]
        if operation == "destroy":
            chosen.pop("data", None)
            chosen["destroyTime"] = _now()
        sm.nosql.put(_COLLECTION, secret_id, secret)  # type: ignore[arg-type]
        return _public(chosen)

    return None


#: Operation names used before the REST paths were parsed exactly.
_LEGACY_NAMES = {"disableVersion": "disable", "enableVersion": "enable", "destroyVersion": "destroy"}


def _secret_resource(secret: dict, full_name: str) -> dict:
    """A Secret resource (no versions, no payloads)."""
    out = {k: v for k, v in secret.items() if k != "versions"}
    out["name"] = secret.get("name", full_name)
    return out
