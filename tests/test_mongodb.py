"""The MongoDB emulator: query, update and aggregation semantics, indexes, BSON types."""
import datetime

import pytest

import mockmesh

pymongo = pytest.importorskip("pymongo")
pytestmark = pytest.mark.mockmesh(providers=["mongodb"])


@pytest.fixture
def orders(mockmesh):
    db = pymongo.MongoClient("mongodb://localhost/shop").get_default_database()
    db.customers.insert_many([{"_id": "c1", "name": "Ada", "tier": "gold"}, {"_id": "c2", "name": "Alan"}])
    db.orders.insert_many([
        {"_id": 1, "customer": "c1", "status": "paid", "total": 30, "tags": ["new", "gift"],
         "items": [{"sku": "pen", "qty": 2}, {"sku": "ink", "qty": 1}], "ship": {"city": "London"}},
        {"_id": 2, "customer": "c2", "status": "paid", "total": 12.5, "tags": ["repeat"],
         "items": [{"sku": "pad", "qty": 5}], "ship": {"city": "Paris"}},
        {"_id": 3, "customer": "c1", "status": "open", "total": 7, "tags": [], "items": []},
    ])
    return db.orders


def _ids(cursor):
    return [doc["_id"] for doc in cursor]


def test_queries_follow_mongodb_semantics(orders):
    assert _ids(orders.find({"tags": "gift"})) == [1]                          # array contains
    assert _ids(orders.find({"items.sku": "pad"})) == [2]                      # path through an array
    assert _ids(orders.find({"ship.city": {"$in": ["Paris", "Rome"]}})) == [2]
    assert _ids(orders.find({"items": {"$elemMatch": {"sku": "pen", "qty": {"$gte": 2}}}})) == [1]
    assert _ids(orders.find({"tags": {"$size": 0}})) == [3]
    assert _ids(orders.find({"ship": {"$exists": False}})) == [3]
    assert _ids(orders.find({"ship.city": {"$regex": "^lon", "$options": "i"}})) == [1]
    assert _ids(orders.find({"$or": [{"total": {"$lt": 10}}, {"tags": {"$all": ["new", "gift"]}}]})) == [1, 3]
    assert _ids(orders.find({"total": {"$not": {"$gt": 10}}})) == [3]
    assert _ids(orders.find({"$expr": {"$gt": ["$total", 20]}})) == [1]
    assert _ids(orders.find({"total": {"$type": "double"}})) == [2]
    assert orders.find_one(2)["status"] == "paid"                              # find_one(<_id>)


def test_cursor_sort_projection_and_helpers(orders):
    cursor = orders.find({}, {"total": 1, "ship.city": 1}).sort([("status", 1), ("total", -1)]).skip(1).limit(2)
    assert list(cursor) == [{"_id": 1, "total": 30, "ship": {"city": "London"}},
                            {"_id": 2, "total": 12.5, "ship": {"city": "Paris"}}]
    assert next(orders.find({}, {"items": 0, "tags": 0, "_id": 0}).sort("total", -1))["total"] == 30
    assert orders.count_documents({"status": "paid"}) == 2
    assert sorted(orders.distinct("items.sku")) == ["ink", "pad", "pen"]
    assert orders.find().sort("total").to_list(1)[0]["_id"] == 3


def test_update_operators_and_upserts(orders):
    from pymongo import ReturnDocument

    orders.update_one({"_id": 1}, {"$push": {"tags": {"$each": ["vip", "rush"], "$slice": -3}},
                                   "$inc": {"total": 5}, "$set": {"ship.zip": "N1"}, "$rename": {"status": "state"}})
    orders.update_one({"_id": 1, "items.sku": "ink"}, {"$inc": {"items.$.qty": 4}})
    orders.update_many({}, {"$pull": {"items": {"qty": {"$gte": 5}}}, "$addToSet": {"tags": "seen"}})
    first = orders.find_one({"_id": 1})
    assert first["tags"] == ["gift", "vip", "rush", "seen"] and first["total"] == 35
    assert first["ship"] == {"city": "London", "zip": "N1"} and first["state"] == "paid" and "status" not in first
    assert first["items"] == [{"sku": "pen", "qty": 2}]  # ink went to 5 and was pulled
    assert orders.find_one({"_id": 2})["items"] == []

    result = orders.update_one({"customer": "c9"}, {"$set": {"status": "open"}, "$setOnInsert": {"total": 0}},
                               upsert=True)
    assert result.matched_count == 0 and result.upserted_id is not None
    assert orders.find_one({"customer": "c9"}, {"_id": 0}) == {"customer": "c9", "status": "open", "total": 0}

    after = orders.find_one_and_update({"_id": 3}, {"$set": {"status": "paid"}}, projection={"status": 1},
                                       return_document=ReturnDocument.AFTER)
    assert after == {"_id": 3, "status": "paid"}
    assert orders.find_one_and_delete({"status": "paid"}, sort=[("total", -1)])["_id"] == 2
    with pytest.raises(ValueError, match=r"\$ operators"):
        orders.update_one({"_id": 1}, {"total": 1})


def test_aggregation_pipeline(orders):
    revenue = list(orders.aggregate([
        {"$match": {"status": "paid"}},
        {"$unwind": "$items"},
        {"$group": {"_id": "$customer", "units": {"$sum": "$items.qty"}, "orders": {"$addToSet": "$_id"}}},
        {"$lookup": {"from": "customers", "localField": "_id", "foreignField": "_id", "as": "customer"}},
        {"$project": {"name": {"$first": "$customer.name"}, "units": 1, "orders": {"$size": "$orders"}}},
        {"$sort": {"units": -1}},
    ]))
    assert revenue == [{"_id": "c2", "units": 5, "name": "Alan", "orders": 1},
                       {"_id": "c1", "units": 3, "name": "Ada", "orders": 1}]
    assert list(orders.aggregate([{"$match": {"total": {"$gt": 10}}}, {"$count": "n"}])) == [{"n": 2}]
    labelled = orders.aggregate([{"$addFields": {"size": {"$cond": [{"$gte": ["$total", 20]}, "big", "small"]}}},
                                 {"$sortByCount": "$size"}])
    assert list(labelled) == [{"_id": "small", "count": 2}, {"_id": "big", "count": 1}]


def test_unsupported_features_fail_loudly_in_strict_mode():
    mockmesh.initialize(persist=False, providers=["mongodb"], strict=True)
    with pytest.raises(mockmesh.InterceptError):
        pymongo.MongoClient()["app"]["orders"].aggregate([{"$facet": {}}])


def test_unique_indexes_and_bulk_write(mockmesh):
    from pymongo import DeleteOne, InsertOne, UpdateOne
    from pymongo.errors import BulkWriteError, DuplicateKeyError

    users = pymongo.MongoClient()["app"]["users"]
    assert users.create_index("email", unique=True) == "email_1"
    users.insert_one({"email": "ada@example.com"})
    with pytest.raises(DuplicateKeyError):
        users.insert_one({"email": "ada@example.com"})
    with pytest.raises(BulkWriteError):
        users.insert_many([{"email": "b@example.com"}, {"email": "b@example.com"}])
    assert users.index_information()["email_1"] == {"key": [("email", 1)], "unique": True}

    result = users.bulk_write([InsertOne({"email": "c@example.com"}),
                               UpdateOne({"email": "c@example.com"}, {"$set": {"name": "C"}}),
                               UpdateOne({"email": "d@example.com"}, {"$set": {"name": "D"}}, upsert=True),
                               DeleteOne({"email": "ada@example.com"})])
    assert (result.inserted_count, result.modified_count, result.upserted_count, result.deleted_count) == (1, 1, 1, 1)
    users.drop_index("email_1")
    users.insert_one({"email": "c@example.com"})  # no longer unique


def test_bson_types_survive_a_restart(tmp_path):
    from bson import ObjectId

    mockmesh.initialize(storage_path=tmp_path, providers=["mongodb"])
    events = pymongo.MongoClient()["app"]["events"]
    doc = {"at": datetime.datetime(2024, 5, 1, 10, 0, 0, 123456)}
    inserted = events.insert_one(doc).inserted_id
    assert isinstance(inserted, ObjectId) and doc["_id"] == inserted  # like pymongo, the _id is added to doc
    mockmesh.shutdown()

    mockmesh.initialize(storage_path=tmp_path, providers=["mongodb"])
    found = pymongo.MongoClient()["app"]["events"].find_one({"_id": ObjectId(str(inserted))})
    assert found["at"] == datetime.datetime(2024, 5, 1, 10, 0, 0, 123000)  # BSON keeps milliseconds
