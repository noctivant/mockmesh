"""
mockmesh.storage
~~~~~~~~~~~~~~~~
Local persistence layer for MockMesh.

Exposes three backends through a single :class:`StorageManager` façade:

* :class:`~mockmesh.storage.sql.SQLStorage`   – SQLite-backed relational store
* :class:`~mockmesh.storage.nosql.NoSQLStorage` – JSON-file document store
* :class:`~mockmesh.storage.blob.BlobStorage`   – filesystem object store

Quick start::

    from mockmesh.storage.manager import StorageManager

    sm = StorageManager()   # defaults to ~/.mockmesh/
    sm.initialize()

    sm.s3_put("my-bucket", "hello.txt", b"Hello World")
    obj = sm.s3_get("my-bucket", "hello.txt")

    sm.dynamo_put("users", {"id": {"S": "u-001"}, "name": {"S": "Alice"}})
    item = sm.dynamo_get("users", {"id": {"S": "u-001"}})
"""

from mockmesh.storage.base import BaseStorage
from mockmesh.storage.blob import BlobStorage
from mockmesh.storage.manager import StorageManager
from mockmesh.storage.nosql import NoSQLStorage
from mockmesh.storage.sql import SQLStorage

__all__ = [
    "StorageManager",
    "BaseStorage",
    "SQLStorage",
    "NoSQLStorage",
    "BlobStorage",
]
