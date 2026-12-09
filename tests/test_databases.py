import pytest

pytestmark = pytest.mark.mockmesh(providers=["sql", "mongodb", "redis"])


def test_psycopg2_crud(mockmesh):
    psycopg2 = pytest.importorskip("psycopg2")
    conn = psycopg2.connect(host="db", dbname="shop", user="u", password="p")
    cur = conn.cursor()
    cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)")
    cur.executemany("INSERT INTO items (id, name, qty) VALUES (%s, %s, %s)",
                    [(1, "apple", 3), (2, "pear", 0), (3, "plum", 7)])
    conn.commit()

    cur.execute("SELECT name FROM items WHERE qty > %s ORDER BY name", (0,))
    assert cur.fetchall() == [("apple",), ("plum",)]

    cur.execute("UPDATE items SET qty = qty + 1 WHERE id = %s", (2,))
    cur.execute("SELECT qty FROM items WHERE id = 2")
    assert cur.fetchone() == (1,)


def test_sql_databases_are_isolated(mockmesh):
    pymysql = pytest.importorskip("pymysql")
    a = pymysql.connect(database="a").cursor()
    b = pymysql.connect(database="b").cursor()
    a.execute("CREATE TABLE t (x INTEGER)")
    a.execute("INSERT INTO t VALUES (1)")
    b.execute("CREATE TABLE t (x INTEGER)")
    b.execute("SELECT COUNT(*) FROM t")
    assert b.fetchone() == (0,)


def test_sql_custom_handler(mockmesh):
    psycopg2 = pytest.importorskip("psycopg2")

    @mockmesh.register_handler("sql", "SELECT version()")
    def version(sql):
        return [{"version": "PostgreSQL 16 (mock)"}]

    cur = psycopg2.connect(dbname="x").cursor()
    cur.execute("SELECT   version()")
    assert cur.fetchone() == ("PostgreSQL 16 (mock)",)
    assert cur.description[0][0] == "version"


def test_pymongo_round_trip(mockmesh):
    pymongo = pytest.importorskip("pymongo")
    users = pymongo.MongoClient("mongodb://localhost:27017")["app"]["users"]
    users.insert_many([{"name": "ada", "age": 36}, {"name": "alan", "age": 41}])
    assert users.find_one({"name": "ada"})["age"] == 36
    assert sorted(u["name"] for u in users.find({"age": {"$gt": 40}})) == ["alan"]
    users.update_one({"name": "ada"}, {"$set": {"age": 37}})
    assert users.find_one({"name": "ada"})["age"] == 37
    assert users.count_documents({}) == 2


def test_redis_round_trip_and_from_url(mockmesh):
    redis = pytest.importorskip("redis")
    r = redis.Redis(host="cache", decode_responses=True)
    r.set("greeting", "hi", ex=60)
    assert r.get("greeting") == "hi"
    r.hset("user:1", mapping={"name": "ada"})
    assert r.hgetall("user:1") == {"name": "ada"}

    r2 = redis.from_url("redis://cache:6379/0", decode_responses=True)
    assert r2.get("greeting") == "hi"


def test_patches_are_removed_after_shutdown():
    psycopg2 = pytest.importorskip("psycopg2")
    redis = pytest.importorskip("redis")
    import mockmesh

    original_connect, original_redis = psycopg2.connect, redis.Redis
    with mockmesh.engine(persist=False, providers=["sql", "redis"]):
        assert psycopg2.connect is not original_connect
        assert redis.Redis is not original_redis
    assert psycopg2.connect is original_connect
    assert redis.Redis is original_redis


def test_sql_real_engine_features(mockmesh):
    psycopg2 = pytest.importorskip("psycopg2")
    cur = psycopg2.connect(dbname="shop").cursor()
    cur.execute("""
        CREATE TABLE customers (
            id SERIAL PRIMARY KEY,
            name VARCHAR(100) NOT NULL,
            email VARCHAR(255) UNIQUE,
            vip BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT NOW()
        )
    """)
    cur.execute("CREATE TABLE orders (id SERIAL PRIMARY KEY, customer_id INT, total NUMERIC(10,2))")
    cur.execute("INSERT INTO customers (name, email, vip) VALUES (%(n)s, %(e)s, %(v)s) RETURNING id",
                {"n": "Ada", "e": "ada@x.io", "v": True})
    ada = cur.fetchone()[0]
    cur.execute("INSERT INTO customers (name, email) VALUES (%s, %s) RETURNING id", ("Alan", "alan@x.io"))
    alan = cur.fetchone()[0]
    cur.executemany("INSERT INTO orders (customer_id, total) VALUES (%s, %s)",
                    [(ada, 10), (ada, 15.5), (alan, 7)])

    cur.execute("""
        SELECT c.name, COUNT(o.id), SUM(o.total)
        FROM customers c JOIN orders o ON o.customer_id = c.id
        GROUP BY c.name ORDER BY SUM(o.total) DESC
    """)
    assert cur.fetchall() == [("Ada", 2, 25.5), ("Alan", 1, 7)]

    cur.execute("SELECT vip FROM customers ORDER BY id")
    assert cur.fetchall() == [(True,), (False,)]  # BOOLEAN columns come back as bool

    cur.execute("SELECT name FROM customers WHERE name ILIKE %s AND email LIKE '%%@x.io'", ("a%",))
    assert sorted(r[0] for r in cur.fetchall()) == ["Ada", "Alan"]

    cur.execute("SELECT created_at IS NOT NULL, version() FROM customers WHERE id = %s", (ada,))
    has_ts, version = cur.fetchone()
    assert has_ts and "PostgreSQL" in version


def test_sql_unique_violation_raises_driver_error(mockmesh):
    psycopg2 = pytest.importorskip("psycopg2")
    cur = psycopg2.connect(dbname="shop").cursor()
    cur.execute("CREATE TABLE users (id SERIAL PRIMARY KEY, email TEXT UNIQUE)")
    cur.execute("INSERT INTO users (email) VALUES (%s)", ("a@x.io",))
    with pytest.raises(psycopg2.IntegrityError):
        cur.execute("INSERT INTO users (email) VALUES (%s)", ("a@x.io",))


def test_mysql_dialect(mockmesh):
    pymysql = pytest.importorskip("pymysql")
    cur = pymysql.connect(database="app").cursor()
    cur.execute("""
        CREATE TABLE `items` (
            `id` INT UNSIGNED NOT NULL AUTO_INCREMENT,
            `sku` VARCHAR(20) NOT NULL COMMENT 'stock keeping unit',
            `active` TINYINT(1) DEFAULT 1,
            PRIMARY KEY (`id`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """)
    cur.execute("INSERT IGNORE INTO items (sku) VALUES (%s)", ("A-1",))
    assert cur.lastrowid == 1
    cur.execute("SET NAMES utf8mb4")  # session statements are accepted
    cur.execute("SELECT id, sku, active FROM items")
    assert cur.fetchall() == [(1, "A-1", True)]


def test_unsupported_sql_is_lenient_by_default_and_strict_in_error_mode():
    psycopg2 = pytest.importorskip("psycopg2")
    import mockmesh

    with mockmesh.engine(persist=False, providers=["sql"]):
        cur = psycopg2.connect(dbname="x").cursor()
        cur.execute("SELECT * FROM missing_table")
        assert cur.fetchall() == []

    with mockmesh.engine(persist=False, providers=["sql"], fallback_mode="error"):
        cur = psycopg2.connect(dbname="x").cursor()
        with pytest.raises(psycopg2.ProgrammingError):
            cur.execute("SELECT * FROM missing_table")


def test_sql_data_persists_and_reset_clears(tmp_path):
    psycopg2 = pytest.importorskip("psycopg2")
    import mockmesh

    store = str(tmp_path / "state")
    with mockmesh.engine(storage_path=store, providers=["sql"]):
        cur = psycopg2.connect(dbname="keep").cursor()
        cur.execute("CREATE TABLE t (v TEXT)")
        cur.execute("INSERT INTO t VALUES ('x')")
    with mockmesh.engine(storage_path=store, providers=["sql"]) as engine:
        cur = psycopg2.connect(dbname="keep").cursor()
        cur.execute("SELECT v FROM t")
        assert cur.fetchall() == [("x",)]
        engine.reset()
        cur.execute("SELECT v FROM t")
        assert cur.fetchall() == []


def test_redis_bytes_ttl_and_pipeline(mockmesh):
    redis = pytest.importorskip("redis")
    import time

    r = redis.Redis()
    r.set("raw", b"\x00\xffbin")
    assert r.get("raw") == b"\x00\xffbin"

    r.set("short", "v", px=50)
    assert 0 <= r.pttl("short") <= 50 and r.ttl("plain-missing") == -2
    time.sleep(0.08)
    assert r.get("short") is None and r.exists("short") == 0

    r.set("counter", 1, ex=100)
    r.incr("counter")
    assert r.get("counter") == b"2" and r.ttl("counter") > 0  # INCR keeps the TTL

    with r.pipeline() as pipe:
        pipe.set("a", 1).incr("a").get("a")
        assert pipe.execute() == [True, 2, b"2"]


def test_storage_seeding_for_redis(mockmesh):
    redis = pytest.importorskip("redis")
    mockmesh.storage.redis_set(0, "greeting", "hello")
    mockmesh.storage.redis_set(0, "session:1", {"token": "abc"})
    mockmesh.storage.redis_set(0, "queue", ["a", "b"])
    mockmesh.storage.redis_set(0, "raw", {"type": "string", "value": "legacy", "ttl": -1})

    r = redis.Redis(decode_responses=True)
    assert r.get("greeting") == "hello"
    assert r.hget("session:1", "token") == "abc"
    assert r.lrange("queue", 0, -1) == ["a", "b"]
    assert r.get("raw") == "legacy"


def test_sql_transactions_commit_rollback_and_savepoints(mockmesh):
    psycopg2 = pytest.importorskip("psycopg2")
    conn = psycopg2.connect(dbname="shop")
    cur = conn.cursor()
    cur.execute("CREATE TABLE orders (id INT PRIMARY KEY)")
    conn.commit()

    cur.execute("INSERT INTO orders VALUES (1)")
    conn.rollback()                                   # undone
    cur.execute("INSERT INTO orders VALUES (2)")
    conn.commit()
    conn.rollback()                                   # nothing left to undo
    with pytest.raises(RuntimeError):
        with conn:                                    # rolls back on error
            cur.execute("INSERT INTO orders VALUES (3)")
            raise RuntimeError("boom")
    cur.execute("BEGIN")
    cur.execute("INSERT INTO orders VALUES (4)")
    cur.execute("SAVEPOINT s1")
    cur.execute("INSERT INTO orders VALUES (5)")
    cur.execute("ROLLBACK TO SAVEPOINT s1")
    cur.execute("COMMIT")
    conn.autocommit = True
    cur.execute("INSERT INTO orders VALUES (6)")
    conn.rollback()                                   # autocommit: already committed

    cur.execute("SELECT id FROM orders ORDER BY id")
    assert [r[0] for r in cur.fetchall()] == [2, 4, 6]


def test_pymysql_autocommit_method_and_ddl(mockmesh):
    pymysql = pytest.importorskip("pymysql")
    conn = pymysql.connect(database="shop2")
    cur = conn.cursor()
    cur.execute("CREATE TABLE t (id INT)")
    cur.execute("INSERT INTO t VALUES (1)")
    conn.rollback()                                   # the insert is undone, MySQL DDL is not
    conn.autocommit(True)
    assert conn.get_autocommit() is True
    cur.execute("INSERT INTO t VALUES (2)")
    conn.rollback()
    cur.execute("SELECT id FROM t")
    assert [r[0] for r in cur.fetchall()] == [2]


def test_asyncpg_transaction_blocks(mockmesh):
    import asyncio

    asyncpg = pytest.importorskip("asyncpg")

    async def run():
        conn = await asyncpg.connect(database="jobs")
        await conn.execute("CREATE TABLE j (id INT)")
        with pytest.raises(ValueError):
            async with conn.transaction():
                await conn.execute("INSERT INTO j VALUES (1)")
                raise ValueError
        async with conn.transaction():
            await conn.execute("INSERT INTO j VALUES (2)")
        return [r["id"] for r in await conn.fetch("SELECT id FROM j")]

    assert asyncio.run(run()) == [2]
