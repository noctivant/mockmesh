from __future__ import annotations

import copy
import json
import uuid
from typing import TYPE_CHECKING, Any, Optional

from mockmesh.config.validation import MATCH_FIELDS
from mockmesh.core.errors import mark_service_error
from mockmesh.core.logger import get_logger
from mockmesh.interceptors.client_adapter import command
from mockmesh.interceptors.common import DONE, AsyncAdapter, Done, resolved
from mockmesh.interceptors.nosql.mongo_query import (
    MISSING,
    apply_update,
    get_path,
    is_update,
    matches,
    project,
    sort_documents,
    upsert_seed,
)
from mockmesh.interceptors.nosql.mongo_query import aggregate as run_pipeline
from mockmesh.plugins.base import BasePlugin

try:  # BSON values (ObjectId, datetime …) are stored as extended JSON, so they survive a restart
    from bson import ObjectId, json_util
except ImportError:  # pragma: no cover - pymongo not installed
    ObjectId = json_util = None

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_log = get_logger("interceptors.mongodb")


def _new_id() -> Any:
    return ObjectId() if ObjectId is not None else str(uuid.uuid4())


def _encode(doc: dict) -> dict:
    return json.loads(json_util.dumps(doc, default=str)) if json_util else doc


def _decode(docs: list) -> list:
    return json_util.loads(json.dumps(docs)) if json_util else docs


def _duplicate(collection: "_MockCollection", index: str, key: dict) -> Exception:
    from pymongo.errors import DuplicateKeyError

    message = f"E11000 duplicate key error collection: {collection.full_name} index: {index} dup key: {key}"
    return mark_service_error(DuplicateKeyError(message, 11000, {"code": 11000, "errmsg": message, "keyValue": key}))


def _changed(doc: dict, change: Any, query: Any, replace: bool, inserting: bool = False) -> dict:
    """``doc`` after an update document, an update pipeline or a replacement."""
    if replace:
        return {**({"_id": doc["_id"]} if "_id" in doc else {}), **copy.deepcopy(change)}
    if isinstance(change, list):
        return run_pipeline([doc], change)[0]
    out = copy.deepcopy(doc)
    apply_update(out, change, query=query, inserting=inserting)
    return out


def _distinct(docs: list, key: str) -> list:
    out: list = []
    for doc in docs:
        value = get_path(doc, key, MISSING)
        for v in value if isinstance(value, list) else [value]:
            if v is not MISSING and v not in out:
                out.append(v)
    return out


class _MockInsertOneResult:
    def __init__(self, inserted_id: Any) -> None:
        self.inserted_id = inserted_id
        self.acknowledged = True


class _MockInsertManyResult:
    def __init__(self, inserted_ids: list) -> None:
        self.inserted_ids = inserted_ids
        self.acknowledged = True


class _MockUpdateResult:
    def __init__(self, matched_count: int, modified_count: int, upserted_id: Any = None) -> None:
        self.matched_count = matched_count
        self.modified_count = modified_count
        self.upserted_id = upserted_id
        self.acknowledged = True


def _update_result(changes: list, upserted_id: Any) -> _MockUpdateResult:
    existing = [(before, after) for before, after in changes if before is not None]
    return _MockUpdateResult(len(existing), sum(before != after for before, after in existing), upserted_id)


class _MockDeleteResult:
    def __init__(self, deleted_count: int) -> None:
        self.deleted_count = deleted_count
        self.acknowledged = True


class _MockBulkWriteResult:
    acknowledged = True

    def __init__(self) -> None:
        self.inserted_count = self.matched_count = self.modified_count = self.deleted_count = 0
        self.upserted_ids: dict = {}

    @property
    def upserted_count(self) -> int:
        return len(self.upserted_ids)


class _MockCursor:
    """pymongo-style cursor: ``sort`` / ``skip`` / ``limit`` chain, ``next()``, ``to_list()``; re-iterable."""

    def __init__(self, documents: list, projection: Any = None) -> None:
        self._documents = list(documents)
        self._projection = projection
        self._sort: Any = None
        self._skip_count = self._limit_count = 0
        self._iterator: Any = None

    def _results(self) -> list:
        docs = sort_documents(self._documents, *self._sort) if self._sort else self._documents
        return [project(d, self._projection) for d in docs[self._skip_count:][:self._limit_count or None]]

    def __iter__(self) -> Any:
        return iter(self._results())

    def __next__(self) -> dict:
        if self._iterator is None:
            self._iterator = iter(self._results())
        return next(self._iterator)

    next = __next__

    def __getitem__(self, index: int) -> dict:
        return self._results()[index]

    def sort(self, key_or_list: Any, direction: Optional[int] = None) -> "_MockCursor":
        self._sort = (key_or_list, direction)
        return self

    def limit(self, count: int) -> "_MockCursor":
        self._limit_count = count
        return self

    def skip(self, count: int) -> "_MockCursor":
        self._skip_count = count
        return self

    def rewind(self) -> "_MockCursor":
        self._iterator = None
        return self

    def _chain(self, *args: Any, **kwargs: Any) -> "_MockCursor":
        return self

    batch_size = hint = max_time_ms = collation = comment = allow_disk_use = _chain

    def clone(self) -> "_MockCursor":
        return copy.copy(self).rewind()

    def to_list(self, length: Optional[int] = None) -> list:
        return self._results()[:length or None]

    def distinct(self, key: str) -> list:
        return _distinct(self._results(), key)

    def count(self) -> int:
        return len(self._results())

    def __len__(self) -> int:
        return self.count()

    def close(self) -> None:
        self._iterator = iter(())

    def __enter__(self) -> "_MockCursor":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()


class _MockCollection:
    _plugin: Any = None

    def __init__(self, db_name: str, coll_name: str, sm: "StorageManager") -> None:
        self._db_name = db_name
        self._coll_name = coll_name
        self._sm = sm
        self._collection_key = f"mongo--{db_name}--{coll_name}"
        self._index_key = f"mongoidx--{db_name}--{coll_name}"

    @property
    def name(self) -> str:
        return self._coll_name

    @property
    def full_name(self) -> str:
        return f"{self._db_name}.{self._coll_name}"

    # -- storage ---------------------------------------------------------------

    def _docs(self) -> list[dict]:
        return _decode([r["value"] for r in self._sm.nosql.list(self._collection_key)])

    def _select(self, filter: Any, sort: Any = None) -> list[dict]:
        if filter is not None and not isinstance(filter, dict):
            filter = {"_id": filter}  # find_one(some_id)
        docs = [d for d in self._docs() if matches(d, filter)]
        return sort_documents(docs, sort) if sort else docs

    def _save(self, doc: dict, new: bool = False) -> None:
        if new and self._sm.nosql.get(self._collection_key, str(doc["_id"])) is not None:
            raise _duplicate(self, "_id_", {"_id": doc["_id"]})
        for index, spec in self._indexes().items():
            fields = [field for field, _ in spec["key"]]
            key = [get_path(doc, f) for f in fields]
            if spec.get("unique") and any(other["_id"] != doc["_id"] and [get_path(other, f) for f in fields] == key
                                          for other in self._docs()):
                raise _duplicate(self, index, dict(zip(fields, key)))
        self._sm.nosql.put(self._collection_key, str(doc["_id"]), _encode(doc))

    def _insert(self, document: dict) -> Any:
        if "_id" not in document:
            document["_id"] = _new_id()  # pymongo adds the _id to the caller's document too
        self._save({"_id": document["_id"], **copy.deepcopy(document)}, new=True)
        return document["_id"]

    def _modify(self, filter: Any, change: Any, *, upsert: bool = False, many: bool = False,
                replace: bool = False, sort: Any = None) -> tuple:
        """Update / replace matching documents; ``([(before, after), …], upserted_id)``."""
        if replace == is_update(change) or (not replace and not change):
            raise mark_service_error(ValueError("replacement can not include $ operators" if replace else
                                                "update only works with $ operators"))  # as pymongo does
        targets = self._select(filter, sort)
        changes = []
        for before in targets if many else targets[:1]:
            after = _changed(before, change, filter, replace)
            if after != before:
                self._save(after)
            changes.append((before, after))
        upserted_id = None
        if not targets and upsert:
            after = _changed(upsert_seed(filter if isinstance(filter, dict) else {"_id": filter}), change, filter,
                             replace, inserting=True)
            upserted_id = self._insert(after)
            changes.append((None, after))
        return changes, upserted_id

    def _delete(self, filter: Any, many: bool, sort: Any = None) -> list[dict]:
        docs = self._select(filter, sort)
        for doc in docs if many else docs[:1]:
            self._sm.nosql.delete(self._collection_key, str(doc["_id"]))
        return docs if many else docs[:1]

    def _cursor(self, filter: Any = None, projection: Any = None, skip: int = 0, limit: int = 0,
                sort: Any = None, **kwargs: Any) -> _MockCursor:
        cursor = _MockCursor(self._select(filter), projection).skip(skip).limit(limit)
        return cursor.sort(sort) if sort else cursor

    # -- writes ------------------------------------------------------------------

    def insert_one(self, document: dict, *args: Any, **kwargs: Any) -> _MockInsertOneResult:
        return _MockInsertOneResult(self._insert(document))

    def insert_many(self, documents: list, *args: Any, **kwargs: Any) -> _MockInsertManyResult:
        from pymongo.errors import BulkWriteError, DuplicateKeyError

        ids: list = []
        for document in documents:
            try:
                ids.append(self._insert(document))
            except DuplicateKeyError as exc:
                raise mark_service_error(BulkWriteError({
                    "writeErrors": [{"index": len(ids), "code": 11000, "errmsg": str(exc)}], "nInserted": len(ids)}))
        return _MockInsertManyResult(ids)

    def update_one(self, filter: Any, update: Any, upsert: bool = False, **kwargs: Any) -> _MockUpdateResult:
        return _update_result(*self._modify(filter, update, upsert=upsert, sort=kwargs.get("sort")))

    def update_many(self, filter: Any, update: Any, upsert: bool = False, **kwargs: Any) -> _MockUpdateResult:
        return _update_result(*self._modify(filter, update, upsert=upsert, many=True))

    def replace_one(self, filter: Any, replacement: dict, upsert: bool = False, **kwargs: Any) -> _MockUpdateResult:
        return _update_result(*self._modify(filter, replacement, upsert=upsert, replace=True,
                                            sort=kwargs.get("sort")))

    def find_one_and_update(self, filter: Any, update: Any, projection: Any = None, sort: Any = None,
                            upsert: bool = False, return_document: bool = False, **kwargs: Any) -> Optional[dict]:
        changes, _ = self._modify(filter, update, upsert=upsert, sort=sort)
        doc = changes[0][1 if return_document else 0] if changes else None  # ReturnDocument.AFTER is True
        return None if doc is None else project(doc, projection)

    def find_one_and_replace(self, filter: Any, replacement: dict, projection: Any = None, sort: Any = None,
                             upsert: bool = False, return_document: bool = False, **kwargs: Any) -> Optional[dict]:
        changes, _ = self._modify(filter, replacement, upsert=upsert, sort=sort, replace=True)
        doc = changes[0][1 if return_document else 0] if changes else None
        return None if doc is None else project(doc, projection)

    def find_one_and_delete(self, filter: Any, projection: Any = None, sort: Any = None,
                            **kwargs: Any) -> Optional[dict]:
        docs = self._delete(filter, False, sort)
        return project(docs[0], projection) if docs else None

    def delete_one(self, filter: Any, **kwargs: Any) -> _MockDeleteResult:
        return _MockDeleteResult(len(self._delete(filter, False)))

    def delete_many(self, filter: Any, **kwargs: Any) -> _MockDeleteResult:
        return _MockDeleteResult(len(self._delete(filter, True)))

    def bulk_write(self, requests: list, *args: Any, **kwargs: Any) -> _MockBulkWriteResult:
        """``InsertOne`` / ``UpdateOne`` / ``UpdateMany`` / ``ReplaceOne`` / ``DeleteOne`` / ``DeleteMany``."""
        result = _MockBulkWriteResult()
        for index, op in enumerate(requests):
            kind = type(op).__name__
            if kind == "InsertOne":
                self._insert(op._doc)
                result.inserted_count += 1
            elif kind.startswith("Delete"):
                result.deleted_count += len(self._delete(op._filter, kind == "DeleteMany"))
            else:
                changes, upserted_id = self._modify(op._filter, op._doc, upsert=bool(op._upsert),
                                                    many=kind == "UpdateMany", replace=kind == "ReplaceOne")
                done = _update_result(changes, upserted_id)
                result.matched_count += done.matched_count
                result.modified_count += done.modified_count
                if upserted_id is not None:
                    result.upserted_ids[index] = upserted_id
        return result

    # -- reads -------------------------------------------------------------------

    def find(self, *args: Any, **kwargs: Any) -> _MockCursor:
        return self._cursor(*args, **kwargs)

    def find_one(self, filter: Any = None, *args: Any, **kwargs: Any) -> Optional[dict]:
        return next(iter(self._cursor(filter, *args, **kwargs).limit(1)), None)

    def count_documents(self, filter: dict, skip: int = 0, limit: int = 0, **kwargs: Any) -> int:
        return len(self._select(filter)[skip:][:limit or None])

    def estimated_document_count(self, **kwargs: Any) -> int:
        return len(self._docs())

    def distinct(self, key: str, filter: Optional[dict] = None, **kwargs: Any) -> list:
        return _distinct(self._select(filter), key)

    def aggregate(self, pipeline: list, *args: Any, **kwargs: Any) -> _MockCursor:
        sibling = lambda name: _MockCollection(self._db_name, name, self._sm)._docs()  # noqa: E731
        return _MockCursor(run_pipeline(self._docs(), pipeline, sibling))

    # -- indexes (unique indexes are enforced) -----------------------------------

    def _indexes(self) -> dict:
        return {r["key"]: r["value"] for r in self._sm.nosql.list(self._index_key)}

    def _create_index(self, keys: Any, name: Optional[str] = None, unique: bool = False, **kwargs: Any) -> str:
        pairs = [(keys, 1)] if isinstance(keys, str) else list(keys.items() if isinstance(keys, dict) else keys)
        name = name or "_".join(f"{field}_{direction}" for field, direction in pairs)
        self._sm.nosql.put(self._index_key, name, {"key": [list(p) for p in pairs], "unique": bool(unique)})
        return name

    def create_index(self, keys: Any, **kwargs: Any) -> str:
        return self._create_index(keys, **kwargs)

    def create_indexes(self, indexes: list, **kwargs: Any) -> list[str]:
        return [self._create_index(model.document["key"], **{k: v for k, v in model.document.items() if k != "key"})
                for model in indexes]

    def index_information(self, **kwargs: Any) -> dict:
        info = {"_id_": {"key": [("_id", 1)]}}
        for name, spec in self._indexes().items():
            info[name] = {"key": [tuple(p) for p in spec["key"]], **({"unique": True} if spec["unique"] else {})}
        return info

    def list_indexes(self, **kwargs: Any) -> _MockCursor:
        return _MockCursor([{"v": 2, "key": dict(info.pop("key")), "name": name, **info}
                            for name, info in self.index_information().items()])

    def drop_index(self, index_or_name: Any, **kwargs: Any) -> None:
        name = index_or_name if isinstance(index_or_name, str) else \
            "_".join(f"{field}_{direction}" for field, direction in index_or_name)
        self._sm.nosql.delete(self._index_key, name)

    def _clear(self, key: str) -> None:
        for record in self._sm.nosql.list(key):
            self._sm.nosql.delete(key, record["key"])

    def drop_indexes(self, **kwargs: Any) -> None:
        self._clear(self._index_key)

    def drop(self, **kwargs: Any) -> None:
        self._clear(self._collection_key)
        self._clear(self._index_key)


def _adapt(operation: str, result: Any) -> Any:
    """A handler/rule result as pymongo would return it (lists from ``find`` become cursors)."""
    if operation in ("find", "aggregate") and isinstance(result, list):
        return _MockCursor(result)
    if operation == "insert_one" and not isinstance(result, _MockInsertOneResult):
        return _MockInsertOneResult(result.get("inserted_id") if isinstance(result, dict) else result)
    return result


def _collection_command(fn: Any) -> Any:
    """Run a collection method through the pipeline (``register_handler("mongodb", "users.find")``;
    rules match ``operation``, ``database`` and ``collection``)."""
    import functools

    name = fn.__name__

    @functools.wraps(fn)
    def wrapper(self: "_MockCollection", *args: Any, **kwargs: Any) -> Any:
        db, coll = self._db_name, self._coll_name
        first = args[0] if args and isinstance(args[0], (dict, list)) else None
        return command(
            self._plugin, "mongodb", name, lambda: fn(self, *args, **kwargs),
            target=f"{db}.{coll}", fields={"database": db, "collection": coll},
            params={"args": list(args), "kwargs": kwargs},
            aliases=(f"{coll}.{name}", f"{db}.{coll}.{name}"),
            context={"operation": name, "database": db, "collection": coll, "args": args, "kwargs": kwargs,
                     "filter": kwargs.get("filter", first)},
            adapt=lambda r: _adapt(name, r),
            from_rule=lambda rule: _adapt(name, copy.deepcopy(rule.body)),
        )

    return wrapper


for _name, _fn in list(vars(_MockCollection).items()):
    if callable(_fn) and not _name.startswith("_") and not isinstance(_fn, (property, staticmethod, classmethod)):
        setattr(_MockCollection, _name, _collection_command(_fn))


class _MockDatabase:
    _plugin: Any = None

    def __init__(self, db_name: str, sm: "StorageManager") -> None:
        self._db_name = db_name
        self._sm = sm
        self._collections: dict[str, _MockCollection] = {}

    @property
    def name(self) -> str:
        return self._db_name

    def _get_collection(self, name: str) -> _MockCollection:
        if name not in self._collections:
            coll = self._collections[name] = _MockCollection(self._db_name, name, self._sm)
            coll._plugin = self._plugin
        return self._collections[name]

    def __getitem__(self, name: str) -> _MockCollection:
        return self._get_collection(name)

    def __getattr__(self, name: str) -> _MockCollection:
        if name.startswith("_"):
            raise AttributeError(name)
        return self._get_collection(name)

    def get_collection(self, name: str, *args: Any, **kwargs: Any) -> _MockCollection:
        return self._get_collection(name)

    def list_collection_names(self, *args: Any, **kwargs: Any) -> list[str]:
        prefix = f"mongo--{self._db_name}--"
        all_colls = self._sm.nosql.list_collections()
        return [c[len(prefix):] for c in all_colls if c.startswith(prefix)]

    def create_collection(self, name: str) -> _MockCollection:
        return self._get_collection(name)

    def drop_collection(self, name: str, *args: Any, **kwargs: Any) -> None:
        self._get_collection(name).drop()
        self._collections.pop(name, None)

    def command(self, cmd: Any, **kwargs: Any) -> dict:
        return {"ok": 1}


class _MockMongoClient:
    _plugin: Any = None

    def __init__(self, sm: "StorageManager", *args: Any, **kwargs: Any) -> None:
        self._sm = sm
        self._databases: dict[str, _MockDatabase] = {}
        host = args[0] if args else kwargs.get("host")
        path = host.split("://", 1)[-1].split("/", 1)[1] if isinstance(host, str) and "/" in \
            host.split("://", 1)[-1] else ""
        self._default_database = path.split("?", 1)[0] or None

    def _get_database(self, name: str) -> _MockDatabase:
        if name not in self._databases:
            db = self._databases[name] = _MockDatabase(name, self._sm)
            db._plugin = self._plugin
        return self._databases[name]

    def __getitem__(self, name: str) -> _MockDatabase:
        return self._get_database(name)

    def __getattr__(self, name: str) -> _MockDatabase:
        if name.startswith("_"):
            raise AttributeError(name)
        return self._get_database(name)

    def get_database(self, name: Optional[str] = None, *args: Any, **kwargs: Any) -> _MockDatabase:
        return self._get_database(name or self._default_database or "test")

    def get_default_database(self, default: Optional[str] = None, *args: Any, **kwargs: Any) -> _MockDatabase:
        return self._get_database(self._default_database or default or "test")

    def list_database_names(self) -> list[str]:
        all_colls = self._sm.nosql.list_collections()
        dbs: set[str] = set()
        for c in all_colls:
            if c.startswith("mongo--"):
                parts = c.split("--", 2)
                if len(parts) >= 2:
                    dbs.add(parts[1])
        return sorted(dbs)

    def close(self) -> None:
        pass

    def __enter__(self) -> "_MockMongoClient":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()


# ---------------------------------------------------------------------------
# Async clients: pymongo's ``AsyncMongoClient`` and motor's ``AsyncIOMotorClient``
# ---------------------------------------------------------------------------

class _AsyncMongoCursor(AsyncAdapter):
    """``async for doc in cursor``, ``await cursor.to_list()``; ``sort`` / ``limit`` / ``skip`` chain.

    Awaiting the cursor gives the cursor, so pymongo's ``await coll.aggregate(…)``
    and motor's ``coll.aggregate(…)`` both work.
    """

    def sort(self, *args: Any, **kwargs: Any) -> "_AsyncMongoCursor":
        self._inner.sort(*args, **kwargs)
        return self

    def limit(self, count: int) -> "_AsyncMongoCursor":
        self._inner.limit(count)
        return self

    def skip(self, count: int) -> "_AsyncMongoCursor":
        self._inner.skip(count)
        return self

    async def to_list(self, length: Optional[int] = None, *args: Any, **kwargs: Any) -> list:
        docs = list(self._inner)
        return docs[:length] if length else docs

    def __await__(self) -> Any:
        return resolved(self).__await__()


class _AsyncMongoCollection(AsyncAdapter):
    def find(self, *args: Any, **kwargs: Any) -> _AsyncMongoCursor:
        return _AsyncMongoCursor(self._inner.find(*args, **kwargs))

    def aggregate(self, *args: Any, **kwargs: Any) -> _AsyncMongoCursor:
        return _AsyncMongoCursor(self._inner.aggregate(*args, **kwargs))

    def list_indexes(self, *args: Any, **kwargs: Any) -> _AsyncMongoCursor:
        return _AsyncMongoCursor(self._inner.list_indexes(*args, **kwargs))


class _AsyncMongoDatabase(AsyncAdapter):
    def __getitem__(self, name: str) -> _AsyncMongoCollection:
        return _AsyncMongoCollection(self._inner[name])

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        if hasattr(type(self._inner), name):  # a database method or property
            return super().__getattr__(name)
        return self[name]

    def get_collection(self, name: str, *args: Any, **kwargs: Any) -> _AsyncMongoCollection:
        return self[name]

    async def create_collection(self, name: str, *args: Any, **kwargs: Any) -> _AsyncMongoCollection:
        return self[name]


class _AsyncMongoClient(AsyncAdapter):
    def __getitem__(self, name: str) -> _AsyncMongoDatabase:
        return _AsyncMongoDatabase(self._inner[name])

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        if hasattr(type(self._inner), name):
            return super().__getattr__(name)
        return self[name]

    def get_database(self, name: Optional[str] = None, *args: Any, **kwargs: Any) -> _AsyncMongoDatabase:
        return _AsyncMongoDatabase(self._inner.get_database(name))

    def get_default_database(self, default: Optional[str] = None, *args: Any, **kwargs: Any) -> _AsyncMongoDatabase:
        return _AsyncMongoDatabase(self._inner.get_default_database(default))

    def close(self) -> Done:  # awaited in pymongo, sync in motor
        self._inner.close()
        return DONE

    async def aconnect(self) -> None:
        pass


class MongoDBInterceptor(BasePlugin):
    """Replaces ``pymongo.MongoClient`` (and ``pymongo.AsyncMongoClient`` / motor's
    ``AsyncIOMotorClient``) with a client backed by workspace storage."""

    name = "mongodb"
    rule_fields = MATCH_FIELDS["mongodb"]

    @property
    def _defaults(self) -> dict:  # backwards compatibility
        return self.defaults

    def patch(self) -> None:
        import pymongo

        sm, plugin = self.storage, self

        class MongoClient(_MockMongoClient):
            _plugin = plugin

            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(sm, *args, **kwargs)

        self._patches.patch(pymongo, "MongoClient", MongoClient)

        class AsyncMongoClient(_AsyncMongoClient):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(MongoClient(*args, **kwargs))

        patched = ["pymongo.MongoClient"]
        if hasattr(pymongo, "AsyncMongoClient"):  # pymongo >= 4.9
            self._patches.patch(pymongo, "AsyncMongoClient", AsyncMongoClient)
            patched.append("pymongo.AsyncMongoClient")
        try:
            import motor.motor_asyncio as motor_asyncio  # type: ignore
        except ImportError:
            motor_asyncio = None
        if motor_asyncio is not None:
            self._patches.patch(motor_asyncio, "AsyncIOMotorClient", AsyncMongoClient)
            patched.append("motor.motor_asyncio.AsyncIOMotorClient")
        _log.info("MongoDB interceptor activated", extra={"mm_patched": patched})
