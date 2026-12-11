"""Tests for smongo.client facade API."""

import gc
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from bson import Decimal128
from bson.int64 import Int64
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from smongo.aggregation import Cursor
from smongo.client import Collection, Database, MongoClient


class TestMongoClient:
    def test_local_uri_client(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        assert client.mode == "local"
        assert client.get_local_client() is not None

    def test_local_empty_path_defaults(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        client = MongoClient("local://")
        assert client.mode == "local"
        client.close()

    def test_get_db(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        db = client["mydb"]
        assert isinstance(db, Database)

    def test_get_local_client_remote_raises(self):
        c = MongoClient.__new__(MongoClient)
        c.mode = "remote"
        with pytest.raises(RuntimeError, match="local mode"):
            c.get_local_client()


class TestDatabase:
    def test_get_collection(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        db = client["mydb"]
        coll = db["users"]
        assert isinstance(coll, Collection)

    def test_collection_cached(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        db = client["mydb"]
        c1 = db["users"]
        c2 = db["users"]
        assert c1 is c2

    def test_list_collection_names_local_cache(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        db = client["mydb"]
        db["users"]
        db["orders"]
        names = db.list_collection_names()
        assert set(names) == {"users", "orders"}

    def test_create_collection_validator(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        db = client["mydb"]
        coll = db.create_collection(
            "strict",
            validator={"$jsonSchema": {"required": ["name"]}},
        )
        assert isinstance(coll, Collection)
        with pytest.raises(Exception):
            coll.insert_one({"age": 10})


class TestCollectionFacade:
    @pytest.mark.parametrize("ids", [("longer", "long"), ("long", "longer"), ("value", "")])
    @pytest.mark.parametrize("index_after_insert", [False, True])
    def test_upsert_unique_index_distinct_prefix_ids(self, tmp_path, ids, index_after_insert):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        if not index_after_insert:
            coll.create_index("_id", unique=True)

        def upsert(item_id):
            return coll.find_one_and_update(
                {"_id": item_id, "owner": "alice"},
                {"$set": {"value": item_id}},
                upsert=True,
                return_document=ReturnDocument.AFTER,
            )

        assert upsert(ids[0])["_id"] == ids[0]
        if index_after_insert:
            coll.create_index("_id", unique=True)
        assert upsert(ids[1])["_id"] == ids[1]
        for item_id in ids:
            assert upsert(item_id)["owner"] == "alice"
            with pytest.raises(DuplicateKeyError):
                coll.find_one_and_update(
                    {"_id": item_id, "owner": "bob"},
                    {"$set": {"value": "changed"}},
                    upsert=True,
                )
        assert {doc["_id"] for doc in coll.find({})} == set(ids)
        client.close()
        del coll, client
        gc.collect()
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        assert upsert(ids[1])["_id"] == ids[1]
        assert {doc["_id"] for doc in coll.find({})} == set(ids)
        client.close()

    @pytest.mark.parametrize("operation", ["insert", "upsert", "build"])
    @pytest.mark.parametrize("unique", [False, True])
    def test_index_storage_collision_preserves_entries(self, tmp_path, operation, unique):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        if operation != "build":
            coll.create_index("key", unique=unique)
        coll.insert_one({"_id": "c", "key": "ab"})
        if operation == "upsert":
            coll.find_one_and_update({"_id": "bc", "key": "a"}, {"$set": {"value": 1}}, upsert=True)
        else:
            coll.insert_one({"_id": "bc", "key": "a"})
        if operation == "build":
            coll.create_index("key", unique=unique)
        assert list(coll.find({"key": "ab"})) == [{"_id": "c", "key": "ab"}]
        assert [doc["_id"] for doc in coll.find({"key": "a"})] == ["bc"]
        if unique:
            for key in ("a", "ab"):
                with pytest.raises(DuplicateKeyError):
                    coll.find_one_and_update(
                        {"_id": "duplicate", "key": key}, {"$set": {"value": 1}}, upsert=True
                    )

        assert coll.backend.rebuild_all_indexes() == 1
        assert [doc["_id"] for doc in coll.find({"key": "a"})] == ["bc"]
        assert [doc["_id"] for doc in coll.find({"key": "ab"})] == ["c"]

        client.close()
        del coll, client
        gc.collect()
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        assert [doc["_id"] for doc in coll.find({"key": "a"})] == ["bc"]
        assert [doc["_id"] for doc in coll.find({"key": "ab"})] == ["c"]
        coll.delete_one({"_id": "c"})
        assert [doc["_id"] for doc in coll.find({"key": "a"})] == ["bc"]
        coll.delete_one({"_id": "bc"})
        assert list(coll.find({"key": "a"})) == []
        client.close()

    def test_collision_slot_survives_deleting_and_reusing_original_slot(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.create_index("key", unique=True)
        coll.insert_one({"_id": "c", "key": "ab"})
        coll.insert_one({"_id": "bc", "key": "a"})
        coll.delete_one({"_id": "c"})
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_update(
                {"_id": "other", "key": "a"}, {"$set": {"value": 1}}, upsert=True
            )
        coll.insert_one({"_id": "c", "key": "ab"})
        coll.delete_one({"_id": "bc"})
        assert [doc["_id"] for doc in coll.find({"key": "ab"})] == ["c"]
        assert list(coll.find({"key": "a"})) == []
        client.close()

    @pytest.mark.parametrize("values", [(None, False), (0, "\0\0\0\0")])
    @pytest.mark.parametrize("index_after_insert", [False, True])
    def test_unique_index_distinguishes_colliding_bson_values(
        self, tmp_path, values, index_after_insert
    ):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        if not index_after_insert:
            coll.create_index("key", unique=True)
        for i, value in enumerate(values):
            coll.find_one_and_update({"_id": str(i)}, {"$set": {"key": value}}, upsert=True)
        if index_after_insert:
            coll.create_index("key", unique=True)
        for i, value in enumerate(values):
            assert [doc["_id"] for doc in coll.find({"key": value})] == [str(i)]
            with pytest.raises(DuplicateKeyError):
                coll.find_one_and_update(
                    {"_id": "duplicate"}, {"$set": {"key": value}}, upsert=True
                )
        assert coll.backend.rebuild_all_indexes() == 1
        for i, value in enumerate(values):
            assert [doc["_id"] for doc in coll.find({"key": value})] == [str(i)]
        client.close()

    @pytest.mark.parametrize("values", [(1, Int64(1)), (Int64(0), 0.0), (0.0, -0.0)])
    def test_unique_index_rejects_equivalent_numeric_encodings(self, tmp_path, values):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.create_index("key", unique=True)
        coll.insert_one({"_id": "first", "key": values[0]})
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_update({"_id": "second"}, {"$set": {"key": values[1]}}, upsert=True)
        client.close()

    def test_unique_index_build_rejects_equivalent_numeric_encodings(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.insert_one({"_id": "first", "key": 1})
        coll.insert_one({"_id": "second", "key": Int64(1)})
        with pytest.raises(DuplicateKeyError):
            coll.create_index("key", unique=True)
        client.close()

    @pytest.mark.parametrize(
        "values",
        [
            (Decimal128("1.00"), 1),
            (Decimal128("-0"), -0.0),
            (Decimal128("1.5"), 1.5),
            (Decimal128("NaN"), float("nan")),
            (Decimal128("Infinity"), float("inf")),
            (Decimal128("-Infinity"), float("-inf")),
            (Decimal128("1E+2"), Decimal128("100.00")),
            (Decimal128("1E-6176"), Decimal128("10E-6177")),
            (Decimal128("1E+6144"), Decimal128("10E+6143")),
            (Decimal128("9007199254740992"), 9007199254740992.0),
        ],
    )
    @pytest.mark.parametrize("reverse", [False, True])
    @pytest.mark.parametrize("build", [False, True])
    def test_unique_index_decimal_numeric_equivalence(self, tmp_path, values, reverse, build):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        first, second = values[::-1] if reverse else values
        if not build:
            coll.create_index("key", unique=True)
        coll.insert_one({"_id": "first", "key": first})
        if build:
            coll.insert_one({"_id": "second", "key": second})
            with pytest.raises(DuplicateKeyError):
                coll.create_index("key", unique=True)
        else:
            with pytest.raises(DuplicateKeyError):
                coll.insert_one({"_id": "second", "key": second})
        client.close()

    def test_unique_index_decimal_double_is_not_lossily_rounded(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.create_index("key", unique=True)
        coll.insert_one({"_id": "decimal", "key": Decimal128("0.1")})
        coll.insert_one({"_id": "double", "key": 0.1})
        coll.insert_one({"_id": "large_decimal", "key": Decimal128("9007199254740993")})
        coll.insert_one({"_id": "large_double", "key": 9007199254740992.0})
        assert coll.backend.rebuild_all_indexes() == 1
        client.close()

    @pytest.mark.parametrize(
        "values",
        [
            ({"n": 1}, {"n": Decimal128("1.00")}),
            ({"nested": [{"n": 1.5}]}, {"nested": [{"n": Decimal128("1.50")}]}),
            ([{"n": 0.0}], [{"n": Decimal128("-0")}]),
        ],
    )
    @pytest.mark.parametrize("build", [False, True])
    def test_unique_index_nested_numeric_equivalence(self, tmp_path, values, build):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        if not build:
            coll.create_index("key", unique=True)
        coll.insert_one({"_id": "first", "key": values[0]})
        if build:
            coll.insert_one({"_id": "second", "key": values[1]})
            with pytest.raises(DuplicateKeyError):
                coll.create_index("key", unique=True)
        else:
            with pytest.raises(DuplicateKeyError):
                coll.insert_one({"_id": "second", "key": values[1]})
        client.close()

    def test_compound_nested_numeric_unique_updates_and_rebuild(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.create_index([("owner", 1), ("key", 1)], unique=True)
        coll.insert_one({"_id": "a", "owner": "alice", "key": {"n": [1, 0.1]}})
        coll.insert_one({"_id": "b", "owner": "bob", "key": {"n": [Decimal128("1"), 0.1]}})
        coll.insert_one({"_id": "c", "owner": "alice", "key": {"n": [1, Decimal128("0.1")]}})
        with pytest.raises(DuplicateKeyError):
            coll.update_one({"_id": "b"}, {"$set": {"owner": "alice"}})
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_update(
                {"_id": "d"},
                {"$set": {"owner": "alice", "key": {"n": [1.0, 0.1]}}},
                upsert=True,
            )
        assert coll.find_one({"_id": "b"})["owner"] == "bob"
        assert coll.find_one({"_id": "d"}) is None
        assert coll.backend.rebuild_all_indexes() == 1
        with pytest.raises(DuplicateKeyError):
            coll.insert_one({"owner": "alice", "key": {"n": [Decimal128("1.00"), 0.1]}})
        client.close()

    @pytest.mark.parametrize("build", [False, True])
    def test_nested_numeric_and_string_collation_unique_index(self, tmp_path, build):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        options = {"unique": True, "collation": {"locale": "en", "strength": 2}}
        if not build:
            coll.create_index("key", **options)
        coll.insert_one({"_id": "a", "key": {"text": "Example", "n": [1]}})
        if build:
            coll.insert_one({"_id": "b", "key": {"text": "example", "n": [Decimal128("1")]}})
            with pytest.raises(DuplicateKeyError):
                coll.create_index("key", **options)
        else:
            with pytest.raises(DuplicateKeyError):
                coll.insert_one({"_id": "b", "key": {"text": "example", "n": [Decimal128("1")]}})
            coll.insert_one({"_id": "c", "key": {"n": [1], "text": "Example"}})
            assert coll.backend.rebuild_all_indexes() == 1
        client.close()

    def test_compound_decimal_unique_index_update_and_upsert(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.create_index([("owner", 1), ("key", 1)], unique=True)
        coll.insert_one({"_id": "first", "owner": "alice", "key": Decimal128("1.0")})
        coll.insert_one({"_id": "second", "owner": "bob", "key": 1})
        with pytest.raises(DuplicateKeyError):
            coll.update_one({"_id": "second"}, {"$set": {"owner": "alice"}})
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_update(
                {"_id": "third"}, {"$set": {"owner": "alice", "key": 1.0}}, upsert=True
            )
        assert coll.find_one({"_id": "second"})["owner"] == "bob"
        assert coll.find_one({"_id": "third"}) is None
        assert coll.backend.rebuild_all_indexes() == 1
        client.close()

    def test_unique_index_distinguishes_large_integer_from_rounded_double(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.create_index("key", unique=True)
        coll.insert_one({"_id": "integer", "key": Int64(9007199254740993)})
        coll.insert_one({"_id": "double", "key": 9007199254740992.0})
        assert coll.find_one({"_id": "integer"}) is not None
        assert coll.find_one({"_id": "double"}) is not None
        assert coll.backend.rebuild_all_indexes() == 1
        client.close()

    def test_unique_index_build_applies_collation(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.insert_one({"_id": "first", "key": "Example"})
        coll.insert_one({"_id": "second", "key": "example"})
        with pytest.raises(DuplicateKeyError):
            coll.create_index("key", unique=True, collation={"locale": "en", "strength": 2})
        client.close()

    def test_unique_update_checks_colliding_value_encodings(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.create_index("key", unique=True)
        coll.insert_one({"_id": "null", "key": None})
        coll.insert_one({"_id": "false", "key": False})
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_update({"_id": "null"}, {"$set": {"key": False}})
        assert coll.find_one({"_id": "null"})["key"] is None
        assert coll.find_one({"_id": "false"})["key"] is False
        client.close()

    def test_insert_and_find(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        r = coll.insert_one({"name": "Alice", "age": 30})
        assert len(r.inserted_ids) == 1
        docs = list(coll.find({"name": "Alice"}))
        assert len(docs) == 1
        assert docs[0]["age"] == 30

    def test_find_projection_returns_cursor(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        coll.insert_one({"name": "Alice", "age": 30})
        c = coll.find({}, {"name": 1})
        assert isinstance(c, Cursor)
        doc = c.to_list()[0]
        assert "name" in doc
        assert "age" not in doc

    @pytest.mark.parametrize("indexed", [False, True])
    @pytest.mark.parametrize("projection", [{"_id": 0, "seq": 0}, {"_id": 0, "id": 1}])
    def test_find_sorts_before_projection_skip_limit(self, tmp_path, indexed, projection):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        if indexed:
            coll.create_index("owner")
        for seq in (3, 1, 2, 4):
            coll.insert_one({"id": str(seq), "owner": "u", "updated": "t", "seq": seq})
        docs = list(
            coll.find({"owner": "u"}, projection)
            .sort([("updated", -1), ("seq", -1), ("id", 1)])
            .skip(1)
            .limit(2)
        )
        assert [doc["id"] for doc in docs] == ["3", "2"]
        assert all("_id" not in doc and "seq" not in doc for doc in docs)
        client.close()

    @pytest.mark.parametrize(
        ("projection", "expected"),
        [
            ({"_id": 1}, {"_id": "item"}),
            ({"nested.a": 1}, {"_id": "item", "nested": {"a": 3}}),
            (["nested.a"], {"_id": "item", "nested": {"a": 3}}),
        ],
    )
    def test_find_deferred_projection_uses_find_semantics(self, tmp_path, projection, expected):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.insert_one({"_id": "item", "nested": {"a": 3, "b": 4}})
        assert list(coll.find({}, projection)) == [expected]
        client.close()

    def test_find_invalid_projection_raises_on_empty_collection(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        with pytest.raises(RuntimeError, match="projection"):
            list(coll.find({}, {"a": 1, "b": 0}))
        client.close()

    @pytest.mark.parametrize("projection", [{"_id": 1}, {"owner": 0}, ["owner"]])
    def test_find_one_and_delete_projection_and_owner(self, tmp_path, projection):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.insert_one({"_id": "item", "owner": "alice", "value": 1})
        assert coll.find_one_and_delete({"_id": "item", "owner": "bob"}, projection) is None
        assert coll.find_one({"_id": "item"}) is not None
        deleted = coll.find_one_and_delete({"_id": "item", "owner": "alice"}, projection)
        expected = {
            "{'_id': 1}": {"_id": "item"},
            "{'owner': 0}": {"_id": "item", "value": 1},
            "['owner']": {"_id": "item", "owner": "alice"},
        }
        assert deleted == expected[str(projection)]
        assert coll.find_one_and_delete({"_id": "item"}, projection) is None
        client.close()

    def test_find_one_and_delete_invalid_projection_does_not_delete(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.insert_one({"_id": "item", "owner": "alice", "value": 1})
        with pytest.raises(RuntimeError, match="projection"):
            coll.find_one_and_delete({"_id": "item"}, {"owner": 1, "value": 0})
        assert coll.find_one({"_id": "item"}) is not None
        client.close()

    def test_find_one_and_delete_is_atomic_across_threads(self, tmp_path):
        path = f"local://{tmp_path}/redb"
        client = MongoClient(path)
        coll = client["app"]["items"]
        coll.insert_one({"_id": "item", "owner": "alice"})
        barrier = threading.Barrier(8)

        def delete(_):
            barrier.wait()
            return coll.find_one_and_delete({"_id": "item", "owner": "alice"}, {"_id": 1})

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(delete, range(8)))
        assert results.count({"_id": "item"}) == 1
        assert results.count(None) == 7
        client.close()

    def test_restart_preview_isolation_and_lock_release(self, tmp_path):
        script = """
import sys
from smongo import MongoClient
client = MongoClient('local://' + sys.argv[1])
primary = client['primary']['items']
preview = client['preview']['items']
if sys.argv[2] == 'write':
    primary.insert_one({'_id': 'same', 'owner': 'primary'})
    preview.insert_one({'_id': 'same', 'owner': 'preview'})
    primary.create_index('owner')
elif sys.argv[2] == 'drop':
    assert primary.find_one({'_id': 'same'})['owner'] == 'primary'
    assert preview.find_one({'_id': 'same'})['owner'] == 'preview'
    client.drop_database('preview')
else:
    assert primary.find_one({'_id': 'same'})['owner'] == 'primary'
    assert preview.find_one({'_id': 'same'}) is None
    assert 'owner_1' in [index['name'] for index in primary.list_indexes()]
client.close()
"""
        for action in ("write", "drop", "verify"):
            subprocess.run(
                [sys.executable, "-c", script, str(tmp_path / "store"), action],
                check=True,
                timeout=30,
            )

    @pytest.mark.parametrize(
        "operation",
        ["insert_one", "insert_many", "update_one", "update_many", "replace_one", "find_replace"],
    )
    def test_local_writes_report_pymongo_duplicate_key(self, tmp_path, operation):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["app"]["items"]
        coll.create_index("key", unique=True)
        coll.insert_one({"_id": "first", "key": "taken"})
        coll.insert_one({"_id": "second", "key": "free"})
        with pytest.raises(DuplicateKeyError):
            if operation == "insert_one":
                coll.insert_one({"_id": "third", "key": "taken"})
            elif operation == "insert_many":
                coll.insert_many([{"_id": "third", "key": "taken"}])
            elif operation == "update_one":
                coll.update_one({"_id": "second"}, {"$set": {"key": "taken"}})
            elif operation == "update_many":
                coll.update_many({"_id": "second"}, {"$set": {"key": "taken"}})
            elif operation == "replace_one":
                coll.replace_one({"_id": "second"}, {"key": "taken"})
            else:
                coll.find_one_and_replace({"_id": "second"}, {"key": "taken"})
        assert coll.find_one({"_id": "first"})["key"] == "taken"
        assert coll.find_one({"_id": "second"})["key"] == "free"
        client.close()

    def test_find_one(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        coll.insert_one({"name": "Bob"})
        doc = coll.find_one({"name": "Bob"})
        assert doc is not None
        assert doc["name"] == "Bob"

    def test_aggregate(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        coll.insert_many([{"city": "NYC"}, {"city": "SF"}, {"city": "NYC"}])
        result = coll.aggregate([{"$group": {"_id": "$city", "count": {"$sum": 1}}}])
        nyc = next(r for r in result if r["_id"] == "NYC")
        assert nyc["count"] == 2

    def test_count_documents(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        coll.insert_many([{"x": 1}, {"x": 1}, {"x": 2}])
        assert coll.count_documents({"x": 1}) == 2

    def test_explain(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        plan = coll.explain({"x": 1})
        assert "plan" in plan

    def test_watch(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        stream = coll.watch()
        coll.insert_one({"name": "watch-me"})
        event = stream.try_next()
        stream.close()
        assert event is not None
        assert event["operationType"] == "insert"

    def test_update_one_and_many(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        coll.insert_many([{"x": 1}, {"x": 1}, {"x": 2}])
        r1 = coll.update_one({"x": 1}, {"$set": {"x": 9}})
        r2 = coll.update_many({"x": 1}, {"$set": {"x": 8}})
        assert r1.modified_count == 1
        assert r2.modified_count >= 0

    def test_delete_one_and_many(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        coll.insert_many([{"x": 1}, {"x": 1}, {"x": 2}])
        r1 = coll.delete_one({"x": 1})
        r2 = coll.delete_many({"x": 1})
        assert r1.deleted_count == 1
        assert r2.deleted_count >= 0

    def test_index_methods(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        name = coll.create_index([("age", 1)])
        assert name == "age_1"
        indexes = coll.list_indexes()
        assert any(i["name"] == "age_1" for i in indexes)
        coll.drop_index("age_1")
        indexes2 = coll.list_indexes()
        assert not any(i["name"] == "age_1" for i in indexes2)

    def test_get_oplog_local(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        coll.insert_one({"x": 1})
        oplog = coll.get_oplog()
        assert len(oplog) >= 1

    def test_get_local_collection(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        local_coll = coll.get_local_collection()
        assert local_coll is not None

    def test_find_one_and_update(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        coll.insert_one({"_id": "fau", "x": 1})
        before = coll.find_one_and_update({"_id": "fau"}, {"$set": {"x": 99}})
        assert before["x"] == 1
        assert coll.find_one({"_id": "fau"})["x"] == 99

    def test_find_one_and_update_pymongo_upsert(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["items"]
        query = {"_id": "shared", "owner_id": "alice"}
        update = {"$inc": {"n": 1}, "$setOnInsert": {"created": True}}
        assert coll.find_one_and_update(query, update, upsert=True) is None
        assert coll.find_one_and_update(
            query,
            update,
            projection={"_id": 0, "n": 1, "created": 1},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        ) == {"n": 2, "created": True}
        assert coll.find_one_and_update(
            query,
            {"$set": {"owner_id": "alice2"}},
            ["owner_id"],
            return_document=ReturnDocument.AFTER,
        ) == {"_id": "shared", "owner_id": "alice2"}
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_update(
                {"_id": "shared", "owner_id": "bob"},
                {"$set": {"n": 99}},
                upsert=True,
                return_document=ReturnDocument.AFTER,
            )
        assert coll.find_one({"_id": "shared"})["n"] == 2

    def test_find_one_and_update_invalid_projection_rolls_back(self, tmp_path):
        coll = MongoClient(f"local://{tmp_path}/redb")["mydb"]["items"]
        with pytest.raises(Exception, match="cannot mix"):
            coll.find_one_and_update(
                {"_id": "x"},
                {"$set": {"x": 1}},
                upsert=True,
                projection={"x": 1, "y": 0},
                return_document=ReturnDocument.AFTER,
            )
        assert coll.find_one({"_id": "x"}) is None

    def test_find_one_and_update_returns_the_document_it_updated(self, tmp_path):
        coll = MongoClient(f"local://{tmp_path}/redb")["mydb"]["items"]
        coll.insert_many([{"_id": "a", "rank": 2}, {"_id": "b", "rank": 1}])
        coll.create_index("rank")
        before = coll.find_one_and_update({"rank": {"$gte": 1}}, {"$set": {"changed": True}})
        changed = coll.find_one({"changed": True})
        assert before["_id"] == changed["_id"]

    def test_find_one_and_delete(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        coll.insert_one({"_id": "fad", "x": 1})
        deleted = coll.find_one_and_delete({"_id": "fad"})
        assert deleted["x"] == 1
        assert coll.find_one({"_id": "fad"}) is None

    def test_find_one_and_replace(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        coll.insert_one({"_id": "far", "x": 1, "y": 2})
        before = coll.find_one_and_replace({"_id": "far"}, {"x": 99})
        assert before["x"] == 1
        after = coll.find_one({"_id": "far"})
        assert after["x"] == 99
        assert "y" not in after

    def test_bulk_write_mixed_operations(self, tmp_path):
        from smongo.client import DeleteOne, InsertOne, UpdateOne

        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        coll.insert_many([{"_id": "bw1", "x": 1}, {"_id": "bw2", "x": 2}])
        result = coll.bulk_write(
            [
                InsertOne({"_id": "bw3", "x": 3}),
                UpdateOne({"_id": "bw1"}, {"$set": {"x": 10}}),
                DeleteOne({"_id": "bw2"}),
            ]
        )
        assert result.inserted_count == 1
        assert result.modified_count == 1
        assert result.deleted_count == 1
        assert coll.find_one({"_id": "bw1"})["x"] == 10
        assert coll.find_one({"_id": "bw2"}) is None
        assert coll.find_one({"_id": "bw3"})["x"] == 3

    def test_bulk_write_upsert(self, tmp_path):
        from smongo.client import ReplaceOne, UpdateOne

        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        result = coll.bulk_write(
            [
                UpdateOne({"_id": "up1"}, {"$set": {"x": 1}}, upsert=True),
                ReplaceOne({"_id": "up2"}, {"_id": "up2", "x": 2}, upsert=True),
            ]
        )
        assert result.upserted_count == 2
        assert 0 in result.upserted_ids
        assert coll.find_one({"_id": "up1"})["x"] == 1
        assert coll.find_one({"_id": "up2"})["x"] == 2

    def test_update_one_upsert(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        coll = client["mydb"]["users"]
        r = coll.update_one({"_id": "new"}, {"$set": {"val": 42}}, upsert=True)
        assert r.upserted_id is not None
        assert coll.find_one({"_id": "new"})["val"] == 42

    def test_database_cached(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/redb")
        db1 = client["mydb"]
        db2 = client["mydb"]
        assert db1 is db2


class TestClientRedbDefault:
    """Smoke tests for ``local://`` (redb embedded client)."""

    def test_insert_find_inserted_ids_shape(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/rdb")
        try:
            coll = client["db"]["users"]
            r = coll.insert_one({"name": "Zed", "n": 1})
            assert len(r.inserted_ids) == 1
            docs = list(coll.find({"name": "Zed"}))
            assert len(docs) == 1 and docs[0]["n"] == 1
        finally:
            client.close()

    def test_find_one_projection_redb(self, tmp_path):
        client = MongoClient(f"local://{tmp_path}/rdb")
        try:
            coll = client["db"]["c"]
            coll.insert_one({"a": 1, "b": 2})
            doc = coll.find_one({}, {"a": 1})
            assert doc is not None
            assert doc["a"] == 1
            assert "b" not in doc
        finally:
            client.close()

    def test_aggregate_and_explain_redb(self, tmp_path):
        """``Collection.aggregate`` uses ``find_streaming`` on the backend; redb must implement it."""
        client = MongoClient(f"local://{tmp_path}/rdb")
        try:
            coll = client["db"]["c"]
            coll.insert_many([{"city": "NYC"}, {"city": "SF"}, {"city": "NYC"}])
            rows = list(coll.aggregate([{"$group": {"_id": "$city", "count": {"$sum": 1}}}]))
            nyc = next(r for r in rows if r["_id"] == "NYC")
            assert nyc["count"] == 2
            plan = coll.explain({"city": 1})
            assert "plan" in plan
        finally:
            client.close()


class TestDistinct:
    """Tests for Collection.distinct() with proper MongoDB semantics."""

    def _make_coll(self, tmp_path, name="c"):
        client = MongoClient(f"local://{tmp_path}/rdb")
        return client, client["db"][name]

    def test_basic_distinct(self, tmp_path):
        client, coll = self._make_coll(tmp_path)
        coll.insert_many([{"x": 1}, {"x": 2}, {"x": 1}, {"x": 3}])
        result = coll.distinct("x")
        assert sorted(result) == [1, 2, 3]
        client.close()

    def test_distinct_with_filter(self, tmp_path):
        client, coll = self._make_coll(tmp_path)
        coll.insert_many([{"x": 1, "y": "a"}, {"x": 2, "y": "b"}, {"x": 1, "y": "b"}])
        result = coll.distinct("x", {"y": "b"})
        assert sorted(result) == [1, 2]
        client.close()

    def test_distinct_dotted_path(self, tmp_path):
        client, coll = self._make_coll(tmp_path)
        coll.insert_many([{"a": {"b": 1}}, {"a": {"b": 2}}, {"a": {"b": 1}}])
        result = coll.distinct("a.b")
        assert sorted(result) == [1, 2]
        client.close()

    def test_distinct_null_included(self, tmp_path):
        """Explicit null values should be included in the result."""
        client, coll = self._make_coll(tmp_path)
        coll.insert_many([{"x": 1}, {"x": None}, {"x": 2}])
        result = coll.distinct("x")
        assert None in result
        non_null = [v for v in result if v is not None]
        assert sorted(non_null) == [1, 2]
        client.close()

    def test_distinct_missing_field_excluded(self, tmp_path):
        """Documents where the field is entirely absent yield nothing."""
        client, coll = self._make_coll(tmp_path)
        coll.insert_many([{"x": 1}, {"y": 2}, {"x": 3}])
        result = coll.distinct("x")
        assert sorted(result) == [1, 3]
        client.close()

    def test_distinct_array_flattening(self, tmp_path):
        """Values inside arrays should be flattened (MongoDB semantics)."""
        client, coll = self._make_coll(tmp_path)
        coll.insert_many([{"tags": ["a", "b"]}, {"tags": ["b", "c"]}])
        result = coll.distinct("tags")
        assert sorted(result) == ["a", "b", "c"]
        client.close()

    def test_distinct_dotted_path_through_array(self, tmp_path):
        """Dotted paths through arrays should flatten at each level."""
        client, coll = self._make_coll(tmp_path)
        coll.insert_many(
            [
                {"items": [{"name": "a"}, {"name": "b"}]},
                {"items": [{"name": "b"}, {"name": "c"}]},
            ]
        )
        result = coll.distinct("items.name")
        assert sorted(result) == ["a", "b", "c"]
        client.close()

    def test_distinct_dedup_int_float(self, tmp_path):
        """int(1) and float(1.0) should be treated as the same value."""
        client, coll = self._make_coll(tmp_path)
        coll.insert_many([{"x": 1}, {"x": 1.0}, {"x": 2}])
        result = coll.distinct("x")
        numeric = [v for v in result if v is not None]
        assert len(numeric) == 2
        client.close()

    def test_distinct_empty_collection(self, tmp_path):
        client, coll = self._make_coll(tmp_path)
        result = coll.distinct("x")
        assert result == []
        client.close()
