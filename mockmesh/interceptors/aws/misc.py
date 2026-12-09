"""SSM Parameter Store, Secrets Manager and ElastiCache handlers."""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, Optional

from mockmesh.interceptors.aws.protocol import account_id, api_params, region_for

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager


def _param_out(item: Dict[str, Any], req: dict) -> Dict[str, Any]:
    return {**item, "ARN": f"arn:aws:ssm:{region_for(req)}:{account_id()}:parameter/{item['Name'].lstrip('/')}"}


def handle_ssm(sm: "StorageManager", req: dict, operation: str, params: Optional[dict] = None) -> Optional[dict]:
    p = params if params is not None else api_params(req)

    if operation == "PutParameter":
        name = p.get("Name", "unknown")
        existing = sm.ssm_get(name)
        # Lenient: storage persists between runs, so re-putting without Overwrite must not fail.
        version = int(existing.get("Version", 0)) + 1 if existing else 1
        sm.ssm_put(name=name, value=p.get("Value", ""), param_type=p.get("Type", "String"), version=version)
        return {"Version": version, "Tier": p.get("Tier", "Standard")}

    if operation == "GetParameter":
        item = sm.ssm_get(p.get("Name", ""))
        return {"Parameter": _param_out(item, req)} if item else None

    if operation == "GetParameters":
        names = p.get("Names", [])
        found = {n: sm.ssm_get(n) for n in names}
        if not any(found.values()):
            return None
        return {"Parameters": [_param_out(v, req) for v in found.values() if v],
                "InvalidParameters": [n for n, v in found.items() if not v]}

    if operation == "GetParametersByPath":
        items = sm.ssm_get_by_path(p.get("Path", "/"), recursive=bool(p.get("Recursive", False)))
        return {"Parameters": [_param_out(i, req) for i in items]}

    if operation == "DeleteParameter":
        sm.ssm_delete(p.get("Name", ""))
        return {}

    if operation == "DeleteParameters":
        names = p.get("Names", [])
        deleted = [n for n in names if sm.ssm_delete(n)]
        return {"DeletedParameters": deleted, "InvalidParameters": [n for n in names if n not in deleted]}

    return None


def _secret_value(item: Dict[str, Any]) -> Dict[str, Any]:
    keys = ("ARN", "Name", "VersionId", "SecretString", "SecretBinary", "CreatedDate")
    return {**{k: item[k] for k in keys if k in item}, "VersionStages": ["AWSCURRENT"]}


def handle_secretsmanager(sm: "StorageManager", req: dict, operation: str,
                          params: Optional[dict] = None) -> Optional[dict]:
    p = params if params is not None else api_params(req)

    if operation in ("CreateSecret", "PutSecretValue", "UpdateSecret"):
        name = p.get("Name") or p.get("SecretId", "unknown")
        current = sm.secret_get(name)
        if current is not None:
            name = current["Name"]
        secret = p.get("SecretString")
        if secret is None:
            if operation == "UpdateSecret" and current is not None and "SecretBinary" not in p:
                secret = current.get("SecretString", "")
            else:
                secret = p.get("SecretBinary", "{}")
                if isinstance(secret, bytes):
                    secret = secret.decode("utf-8", errors="replace")
        entry = sm.secret_put(name, secret)
        return {"ARN": entry["ARN"], "Name": entry["Name"], "VersionId": entry["VersionId"]}

    if operation == "GetSecretValue":
        item = sm.secret_get(p.get("SecretId", ""))
        return _secret_value(item) if item else None

    if operation == "DescribeSecret":
        item = sm.secret_get(p.get("SecretId", ""))
        if not item:
            return None
        return {"ARN": item["ARN"], "Name": item["Name"], "CreatedDate": item.get("CreatedDate"),
                "VersionIdsToStages": {item["VersionId"]: ["AWSCURRENT"]}}

    if operation == "DeleteSecret":
        item = sm.secret_delete(p.get("SecretId", ""))
        if not item:
            return None
        return {"ARN": item["ARN"], "Name": item["Name"], "DeletionDate": item.get("CreatedDate")}

    if operation == "ListSecrets":
        return {"SecretList": [{"ARN": s["ARN"], "Name": s["Name"]} for s in sm.secret_list()]}

    return None


def handle_elasticache(sm: "StorageManager", req: dict, operation: str,
                       params: Optional[dict] = None) -> Optional[dict]:
    p = params if params is not None else api_params(req)

    if operation == "CreateCacheCluster":
        cid = p.get("CacheClusterId", "mock-cache")
        attrs = {
            "CacheClusterId": cid,
            "CacheClusterStatus": "available",
            "Engine": p.get("Engine", "redis"),
            "EngineVersion": p.get("EngineVersion", "7.0.12"),
            "CacheNodeType": p.get("CacheNodeType", "cache.t3.micro"),
            "NumCacheNodes": int(p.get("NumCacheNodes", 1)),
            "ARN": f"arn:aws:elasticache:{region_for(req)}:{account_id()}:cluster:{cid}",
        }
        sm.cache_cluster_put(cid, attrs)
        return {"CacheCluster": attrs}

    if operation == "DescribeCacheClusters":
        cid = p.get("CacheClusterId")
        clusters = [sm.cache_cluster_get(cid)] if cid else sm.cache_cluster_list()
        return {"CacheClusters": [c for c in clusters if c]}

    if operation == "DeleteCacheCluster":
        cid = p.get("CacheClusterId", "")
        attrs = sm.cache_cluster_get(cid)
        if attrs is None:
            return None
        sm.cache_cluster_delete(cid)
        return {"CacheCluster": {**attrs, "CacheClusterStatus": "deleting"}}

    if operation == "CreateReplicationGroup":
        rg_id = p.get("ReplicationGroupId", "mock-rg")
        attrs = {
            "ReplicationGroupId": rg_id,
            "Status": "available",
            "Description": p.get("ReplicationGroupDescription", ""),
            "AutomaticFailover": "enabled" if p.get("AutomaticFailoverEnabled") else "disabled",
            "MultiAZ": "enabled" if p.get("MultiAZEnabled") else "disabled",
            "CacheNodeType": p.get("CacheNodeType", "cache.t3.small"),
            "ARN": f"arn:aws:elasticache:{region_for(req)}:{account_id()}:replicationgroup:{rg_id}",
        }
        sm.cache_rg_put(rg_id, attrs)
        return {"ReplicationGroup": attrs}

    if operation == "DescribeReplicationGroups":
        rg_id = p.get("ReplicationGroupId")
        groups = [sm.cache_rg_get(rg_id)] if rg_id else sm.cache_rg_list()
        return {"ReplicationGroups": [g for g in groups if g]}

    if operation == "DeleteReplicationGroup":
        rg_id = p.get("ReplicationGroupId", "")
        attrs = sm.cache_rg_get(rg_id)
        if attrs is None:
            return None
        sm.cache_rg_delete(rg_id)
        return {"ReplicationGroup": {**attrs, "Status": "deleting"}}

    return None
