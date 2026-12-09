"""Async client libraries: aiohttp, the ``azure.*.aio`` SDKs, redis.asyncio,
async SQL drivers and pools, and pymongo's ``AsyncMongoClient``.

The tests drive their coroutines with ``asyncio.run`` so no pytest async
plugin is needed.
"""
import asyncio
import os

import pytest

STORAGE = ("DefaultEndpointsProtocol=https;AccountName=mockaccount;"
           "AccountKey=bW9ja2tleQ==;EndpointSuffix=core.windows.net")


def test_aiohttp_handlers_defaults_and_raise_for_status(mockmesh):
    aiohttp = pytest.importorskip("aiohttp")

    @mockmesh.register_handler("http", "POST https://api.example.com/orders*")
    def create(json=None, headers=None, url=None):
        return 201, {"got": json, "app": headers.get("X-App"), "url": url}

    mockmesh.register_handler("http", "GET https://api.example.com/down", lambda: (503, {"error": "down"}))

    async def main():
        async with aiohttp.ClientSession(headers={"X-App": "shop"}) as session:
            async with session.post("https://api.example.com/orders", json={"id": 1}, params={"v": "2"}) as r:
                assert r.status == 201
                assert await r.json() == {"got": {"id": 1}, "app": "shop",
                                          "url": "https://api.example.com/orders?v=2"}
            async with session.get("https://api.example.com/anything") as r:
                assert r.ok and (await r.json())["mocked"] is True
            r = await session.get("https://api.example.com/down")
            assert r.status == 503
        async with aiohttp.ClientSession(base_url="https://api.example.com", raise_for_status=True) as session:
            with pytest.raises(aiohttp.ClientResponseError) as err:
                await session.get("/down")
            assert err.value.status == 503

    asyncio.run(main())
    assert [c.source for c in mockmesh.calls.filter(provider="http")] == ["handler", "default-rule", "handler", "handler"]


@pytest.fixture
def no_azure_env(monkeypatch):
    for key in list(os.environ):
        if key.startswith(("AZURE_", "IDENTITY_", "MSI_")):
            monkeypatch.delenv(key)


def test_azure_async_sdk_clients(mockmesh, no_azure_env):
    pytest.importorskip("aiohttp")
    blob_aio = pytest.importorskip("azure.storage.blob.aio")
    secrets_aio = pytest.importorskip("azure.keyvault.secrets.aio")
    identity_aio = pytest.importorskip("azure.identity.aio")

    async def main():
        async with blob_aio.BlobServiceClient.from_connection_string(STORAGE) as service:
            container = service.get_container_client("docs")
            await container.create_container()
            await container.upload_blob("a.txt", b"hello async", overwrite=True)
            assert await (await container.download_blob("a.txt")).readall() == b"hello async"
            assert [b.name async for b in container.list_blobs()] == ["a.txt"]
        async with identity_aio.DefaultAzureCredential() as credential, \
                secrets_aio.SecretClient("https://vault.vault.azure.net", credential) as client:
            await client.set_secret("db", "s3cr3t")
            assert (await client.get_secret("db")).value == "s3cr3t"

    asyncio.run(main())


def test_azure_async_service_bus_and_event_hubs(mockmesh, no_azure_env):
    sb_aio = pytest.importorskip("azure.servicebus.aio")
    from azure.servicebus import ServiceBusMessage
    eh_aio = pytest.importorskip("azure.eventhub.aio")
    from azure.eventhub import EventData
    identity_aio = pytest.importorskip("azure.identity.aio")

    async def main():
        async with sb_aio.ServiceBusClient("mock.servicebus.windows.net", identity_aio.DefaultAzureCredential()) as sb:
            async with sb.get_queue_sender("jobs") as sender:
                await sender.send_messages([ServiceBusMessage("a"), ServiceBusMessage("b")])
                batch = await sender.create_message_batch()
                batch.add_message(ServiceBusMessage("c"))
                await sender.send_messages(batch)
            async with sb.get_queue_receiver("jobs") as receiver:
                first = await receiver.receive_messages(max_message_count=2)
                for message in first:
                    await receiver.complete_message(message)
                rest = [str(m) async for m in receiver]
        assert [str(m) for m in first] == ["a", "b"] and rest == ["c"]

        async with eh_aio.EventHubProducerClient("mock.servicebus.windows.net", "clicks",
                                                 identity_aio.DefaultAzureCredential()) as producer:
            batch = await producer.create_batch()
            batch.add(EventData("c1"))
            batch.add(EventData("c2"))
            await producer.send_batch(batch)
        seen = []

        async def on_event(context, event):
            seen.append(event.body_as_str())
            await context.update_checkpoint(event)

        async with eh_aio.EventHubConsumerClient("mock.servicebus.windows.net", "clicks", "$Default",
                                                 identity_aio.DefaultAzureCredential()) as consumer:
            await consumer.receive(on_event=on_event)
            await consumer.receive(on_event=on_event)  # checkpointed: nothing new
        assert seen == ["c1", "c2"]

    asyncio.run(main())


def test_redis_asyncio_shares_data_with_sync_client(mockmesh):
    redis = pytest.importorskip("redis")
    aioredis = pytest.importorskip("redis.asyncio")

    async def main():
        client = aioredis.Redis(host="cache", decode_responses=True)
        assert isinstance(client, aioredis.Redis) and await client.ping()
        await client.set("session", "abc", ex=60)
        assert await client.get("session") == "abc" and 0 < await client.ttl("session") <= 60
        async with client.pipeline() as pipe:
            pipe.incr("hits").incr("hits").get("hits")
            assert await pipe.execute() == [1, 2, "2"]
        await client.aclose()
        async with aioredis.from_url("redis://cache:6379/0") as other:
            assert await other.get("session") == b"abc"

    asyncio.run(main())
    assert redis.Redis(host="cache").get("session") == b"abc"


def test_async_sql_drivers_pools_and_dict_rows(mockmesh):
    aiomysql = pytest.importorskip("aiomysql")
    psycopg = pytest.importorskip("psycopg")
    asyncpg = pytest.importorskip("asyncpg")

    async def main():
        async with aiomysql.connect(host="db", db="shop", cursorclass=aiomysql.DictCursor) as conn:
            cur = await conn.cursor()
            await cur.execute("CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(20))")
            assert await cur.execute("INSERT INTO items VALUES (%s, %s), (%s, %s)", (1, "a", 2, "b")) == 2
            await conn.commit()
            await cur.execute("INSERT INTO items VALUES (3, 'c')")
            await conn.rollback()
            await cur.execute("SELECT id, name FROM items ORDER BY id")
            assert await cur.fetchall() == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]

        pool = await aiomysql.create_pool(host="db", db="shop", minsize=1, maxsize=2)
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT COUNT(*) FROM items")
                assert await cur.fetchone() == (2,)
        pool.close()
        await pool.wait_closed()

        async with await psycopg.AsyncConnection.connect("dbname=app") as conn:
            await conn.execute("CREATE TABLE t (x int)")
            async with conn.transaction():
                await conn.execute("INSERT INTO t VALUES (%s)", (1,))
            with pytest.raises(ValueError):
                async with conn.transaction():
                    await conn.execute("INSERT INTO t VALUES (2)")
                    raise ValueError
            cur = await conn.execute("SELECT x FROM t")
            assert await cur.fetchall() == [(1,)]

        async with asyncpg.create_pool(database="events") as pool:
            await pool.execute("CREATE TABLE e (v int)")
            await pool.executemany("INSERT INTO e VALUES ($1)", [(1,), (2,)])
            async with pool.acquire() as conn:
                async with conn.transaction():
                    await conn.execute("INSERT INTO e VALUES ($1)", 3)
                    with pytest.raises(KeyError):
                        async with conn.transaction():  # nested block = savepoint
                            await conn.execute("INSERT INTO e VALUES ($1)", 4)
                            raise KeyError
            assert await pool.fetchval("SELECT COUNT(*) FROM e") == 3

    asyncio.run(main())


def test_psycopg3_sync_connection_api(mockmesh):
    psycopg = pytest.importorskip("psycopg")
    from psycopg.rows import dict_row

    with psycopg.connect("dbname=app", row_factory=dict_row) as conn:
        conn.execute("CREATE TABLE t (x int)")
        with conn.transaction():
            conn.execute("INSERT INTO t VALUES (1)")
            with pytest.raises(ValueError):
                with conn.transaction():
                    conn.execute("INSERT INTO t VALUES (2)")
                    raise ValueError
        assert conn.execute("SELECT x FROM t").fetchall() == [{"x": 1}]
        with conn.cursor() as cur:
            assert cur.execute("SELECT x FROM t") is cur  # psycopg 3 returns the cursor


def test_dict_cursors_on_sync_drivers(mockmesh):
    pymysql = pytest.importorskip("pymysql")
    psycopg2 = pytest.importorskip("psycopg2")
    cursors = pytest.importorskip("pymysql.cursors")
    extras = pytest.importorskip("psycopg2.extras")

    conn = pymysql.connect(database="shop", cursorclass=cursors.DictCursor)
    cur = conn.cursor()
    cur.execute("CREATE TABLE p (id INT, name TEXT)")
    assert cur.execute("INSERT INTO p VALUES (1, 'a'), (2, 'b')") == 2  # pymysql returns the row count
    cur.execute("SELECT * FROM p ORDER BY id")
    assert cur.fetchall() == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    plain = conn.cursor(cursors.Cursor)
    plain.execute("SELECT name FROM p WHERE id = 2")
    assert plain.fetchone() == ("b",)

    pg = psycopg2.connect(dbname="pg").cursor(cursor_factory=extras.RealDictCursor)
    pg.execute("CREATE TABLE q (x int)")
    pg.execute("INSERT INTO q VALUES (5)")
    pg.execute("SELECT x FROM q")
    row = pg.fetchone()
    assert row == {"x": 5} and row["x"] == row[0] == 5


def test_pymongo_async_client(mockmesh):
    pymongo = pytest.importorskip("pymongo")
    if not hasattr(pymongo, "AsyncMongoClient"):
        pytest.skip("pymongo < 4.9 has no AsyncMongoClient")

    @mockmesh.register_handler("mongodb", "flags.find_one")
    def flag(**_):
        return {"name": "dark-mode", "on": True}

    async def main():
        client = pymongo.AsyncMongoClient("mongodb://db:27017/shop")
        users = client.get_default_database().users
        await users.insert_many([{"name": "ada", "age": 36}, {"name": "bob", "age": 20}, {"name": "cy", "age": 50}])
        assert (await users.find_one({"name": "bob"}))["age"] == 20
        older = await users.find({"age": {"$gt": 25}}).sort("age", -1).to_list()
        assert [u["name"] for u in older] == ["cy", "ada"]
        assert [u["name"] async for u in users.find().limit(2)] == ["ada", "bob"]
        assert (await users.update_one({"name": "ada"}, {"$set": {"age": 37}})).modified_count == 1
        assert await client.shop.list_collection_names() == ["users"]
        assert (await client.shop.flags.find_one({}))["on"] is True
        assert await client.admin.command("ping") == {"ok": 1}
        await client.close()

    asyncio.run(main())
    assert pymongo.MongoClient()["shop"]["users"].count_documents({}) == 3


def test_service_bus_async_admin_client(mockmesh):
    pytest.importorskip("aiohttp")
    admin_aio = pytest.importorskip("azure.servicebus.aio.management")
    conn = "Endpoint=sb://mock.servicebus.windows.net/;SharedAccessKeyName=Root;SharedAccessKey=bW9jaw=="

    async def main():
        async with admin_aio.ServiceBusAdministrationClient.from_connection_string(conn) as admin:
            await admin.create_queue("jobs")
            return [q.name async for q in admin.list_queues()]

    assert asyncio.run(main()) == ["jobs"]
