"""Integration test -- start a real WireServer and connect with pymongo."""

import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock

import pytest
from bson import Decimal128
from bson.int64 import Int64
from pymongo import MongoClient as PyMongoClient
from pymongo import ReturnDocument
from pymongo.errors import (
    ConnectionFailure,
    DuplicateKeyError,
    OperationFailure,
    ServerSelectionTimeoutError,
)

from smongo._smongo_core import RedbLocalClient
from smongo.sync.manager import SyncManager
from smongo.wire.server import WireServer


def _find_free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_for_port(host: str, port: int, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.1)
    raise TimeoutError(f"Port {port} not open after {timeout}s")


@pytest.fixture(scope="class")
def wire_env(tmp_path_factory):
    """Start a fresh WireServer for each test class (RustWireServer / Tokio path)."""
    db_path = str(tmp_path_factory.mktemp("wire_redb"))
    port = _find_free_port()
    # Explicit auth_required=False selects RustWireServer (parity with TLS/auth builds).
    server = WireServer(db_path, host="127.0.0.1", port=port, auth_required=False)
    server.start()
    _wait_for_port("127.0.0.1", port)
    yield server, port
    server.stop()
    time.sleep(0.3)


_coll_counter = 0


@pytest.fixture
def client(wire_env):
    server, port = wire_env
    uri = f"mongodb://127.0.0.1:{port}/?directConnection=true"
    c = PyMongoClient(uri, serverSelectionTimeoutMS=5000)
    yield c
    c.close()


@pytest.fixture
def db(client):
    return client["wiretest"]


@pytest.fixture
def coll(db):
    global _coll_counter
    _coll_counter += 1
    return db[f"items_{_coll_counter}"]


@pytest.mark.parametrize("rust_server", [False, True])
def test_wire_transaction_rejects_shared_embedded_client(tmp_path, rust_server):
    native = RedbLocalClient(str(tmp_path / "shared"))
    port = _find_free_port()
    options = {"auth_required": False} if rust_server else {}
    server = WireServer(local_client=native, host="127.0.0.1", port=port, **options)
    server.start()
    _wait_for_port("127.0.0.1", port)
    client = PyMongoClient(f"mongodb://127.0.0.1:{port}/?directConnection=true")
    try:
        with client.start_session() as session:
            session.start_transaction()
            with pytest.raises(OperationFailure, match="exclusively owned"):
                client.db.items.find_one_and_update(
                    {"_id": "private"}, {"$set": {"value": 1}}, upsert=True, session=session
                )
        assert native.get_db("db").get_collection("items").find_one({"_id": "private"}) is None
    finally:
        client.close()
        server.stop()
        native.close()


@pytest.mark.parametrize("rust_server", [False, True])
def test_wire_transaction_rejects_sync_enabled_server(tmp_path, rust_server):
    sync = Mock(spec=SyncManager)
    port = _find_free_port()
    options = {"auth_required": False} if rust_server else {}
    server = WireServer(str(tmp_path / "sync"), host="127.0.0.1", port=port, sync=sync, **options)
    server.start()
    _wait_for_port("127.0.0.1", port)
    client = PyMongoClient(f"mongodb://127.0.0.1:{port}/?directConnection=true")
    try:
        with client.start_session() as session:
            session.start_transaction()
            with pytest.raises(OperationFailure, match="without sync"):
                client.db.items.find_one_and_update(
                    {"_id": "private"}, {"$set": {"value": 1}}, upsert=True, session=session
                )
        assert client.db.items.find_one({"_id": "private"}) is None
    finally:
        client.close()
        server.stop()


@pytest.mark.parametrize("rust_server", [False, True])
def test_wire_transaction_aborts_on_disconnect(tmp_path, rust_server):
    port = _find_free_port()
    options = {"auth_required": False} if rust_server else {}
    server = WireServer(str(tmp_path / "disconnect"), host="127.0.0.1", port=port, **options)
    server.start()
    _wait_for_port("127.0.0.1", port)
    uri = f"mongodb://127.0.0.1:{port}/?directConnection=true"
    owner = PyMongoClient(uri)
    other = PyMongoClient(uri)
    try:
        session = owner.start_session()
        session.start_transaction()
        owner.db.items.find_one_and_update(
            {"_id": "private"}, {"$set": {"value": 1}}, upsert=True, session=session
        )
        owner.close()
        deadline = time.monotonic() + 5
        while True:
            try:
                result = other.db.items.find_one({"_id": "private"})
                break
            except OperationFailure as exc:
                if time.monotonic() >= deadline:
                    raise AssertionError("disconnected transaction was not released") from exc
                time.sleep(0.05)
        assert result is None
    finally:
        owner.close()
        other.close()
        server.stop()


@pytest.mark.parametrize("rust_server", [False, True])
def test_wire_server_stop_aborts_active_transaction(tmp_path, rust_server):
    port = _find_free_port()
    options = {"auth_required": False} if rust_server else {}
    server = WireServer(str(tmp_path / "shutdown"), host="127.0.0.1", port=port, **options)
    server.start()
    _wait_for_port("127.0.0.1", port)
    client = PyMongoClient(f"mongodb://127.0.0.1:{port}/?directConnection=true")
    try:
        session = client.start_session()
        session.start_transaction()
        client.db.items.find_one_and_update(
            {"_id": "private"}, {"$set": {"value": 1}}, upsert=True, session=session
        )
        server.stop()
        assert not server._local_client.wire_txn_active()
        assert (
            server._local_client.get_db("db").get_collection("items").find_one({"_id": "private"})
            is None
        )
    finally:
        client.close()
        server.stop()


class TestPymongoCRUD:
    def test_database_isolation_and_drop(self, client):
        primary = client["isolation_primary"]["items"]
        preview = client["isolation_preview"]["items"]
        primary.insert_one({"_id": "same", "owner": "primary"})
        preview.insert_one({"_id": "same", "owner": "preview"})
        primary.create_index("owner", name="primary_idx")
        preview.create_index("owner", name="preview_idx")
        assert primary.find_one({"_id": "same"})["owner"] == "primary"
        assert preview.find_one({"_id": "same"})["owner"] == "preview"
        assert {"isolation_primary", "isolation_preview"} <= set(client.list_database_names())
        client.drop_database("isolation_preview")
        assert primary.find_one({"_id": "same"})["owner"] == "primary"
        assert "primary_idx" in primary.index_information()
        assert "isolation_preview" not in client.list_database_names()

    def test_insert_and_find(self, coll):
        coll.insert_one({"name": "Alice", "age": 30})
        docs = list(coll.find({}))
        assert len(docs) == 1
        assert docs[0]["name"] == "Alice"

    def test_insert_many_and_count(self, coll):
        coll.insert_many([{"v": i} for i in range(5)])
        assert coll.count_documents({}) == 5

    def test_find_with_filter(self, coll):
        coll.insert_many([{"x": 1}, {"x": 2}, {"x": 3}])
        docs = list(coll.find({"x": {"$gt": 1}}))
        assert len(docs) == 2

    def test_update_one(self, coll):
        coll.insert_one({"name": "Bob", "score": 10})
        result = coll.update_one({"name": "Bob"}, {"$set": {"score": 99}})
        assert result.modified_count == 1
        doc = coll.find_one({"name": "Bob"})
        assert doc["score"] == 99

    def test_delete_one(self, coll):
        coll.insert_many([{"a": 1}, {"a": 2}])
        result = coll.delete_one({"a": 1})
        assert result.deleted_count == 1
        assert coll.count_documents({}) == 1

    def test_delete_many(self, coll):
        coll.insert_many([{"a": 1}, {"a": 1}, {"a": 2}])
        result = coll.delete_many({"a": 1})
        assert result.deleted_count == 2

    def test_replace_one(self, coll):
        coll.insert_one({"name": "orig", "val": 1})
        result = coll.replace_one({"name": "orig"}, {"name": "replaced", "val": 99})
        assert result.modified_count == 1
        doc = coll.find_one({"name": "replaced"})
        assert doc["val"] == 99

    def test_update_many(self, coll):
        coll.insert_many([{"g": "a", "v": 1}, {"g": "a", "v": 2}, {"g": "b", "v": 3}])
        result = coll.update_many({"g": "a"}, {"$inc": {"v": 10}})
        assert result.modified_count == 2


class TestPymongoFindAdvanced:
    def test_sort_before_excluding_sort_key(self, coll):
        coll.insert_many([{"_id": str(i), "seq": i} for i in (3, 1, 2, 4)])
        docs = list(coll.find({}, {"seq": 0}).sort("seq", -1).skip(1).limit(2))
        assert [doc["_id"] for doc in docs] == ["3", "2"]
        assert all("seq" not in doc for doc in docs)

    def test_find_with_sort(self, coll):
        coll.insert_many([{"v": 3}, {"v": 1}, {"v": 2}])
        docs = list(coll.find({}).sort("v", 1))
        assert [d["v"] for d in docs] == [1, 2, 3]

    def test_find_with_skip_and_limit(self, coll):
        coll.insert_many([{"v": i} for i in range(10)])
        docs = list(coll.find({}).sort("v", 1).skip(3).limit(2))
        assert len(docs) == 2
        assert docs[0]["v"] == 3
        assert docs[1]["v"] == 4

    def test_find_with_projection(self, coll):
        coll.insert_one({"a": 1, "b": 2, "c": 3})
        doc = coll.find_one({}, {"a": 1, "_id": 0})
        assert "a" in doc
        assert "b" not in doc

    def test_distinct(self, coll):
        coll.insert_many([{"c": "x"}, {"c": "y"}, {"c": "x"}])
        vals = coll.distinct("c")
        assert sorted(vals) == ["x", "y"]

    def test_large_cursor_iteration(self, coll):
        coll.insert_many([{"i": n} for n in range(200)])
        docs = list(coll.find({}))
        assert len(docs) == 200


class TestPymongoFindAndModify:
    def test_find_and_modify_transaction_isolation_commit_and_abort(self, client, wire_env, coll):
        server, port = wire_env
        other = PyMongoClient(
            f"mongodb://127.0.0.1:{port}/?directConnection=true",
            serverSelectionTimeoutMS=5000,
        )
        try:
            with client.start_session() as session:
                session.start_transaction()
                assert (
                    coll.find_one_and_update(
                        {"_id": "item"},
                        {"$set": {"owner": "alice", "seq": 2}},
                        upsert=True,
                        return_document=ReturnDocument.AFTER,
                        session=session,
                    )["_id"]
                    == "item"
                )
                with pytest.raises(OperationFailure, match="another connection or session"):
                    other[coll.database.name][coll.name].find_one_and_delete({"_id": "item"})
                session.commit_transaction()
            assert coll.find_one({"_id": "item"})["owner"] == "alice"
            with client.start_session() as session:
                session.start_transaction()
                assert (
                    coll.find_one_and_replace({"_id": "item"}, {"owner": "bob"}, session=session)[
                        "owner"
                    ]
                    == "alice"
                )
                session.abort_transaction()
            assert coll.find_one({"_id": "item"})["owner"] == "alice"
        finally:
            other.close()

    def test_find_and_modify_transaction_sort_projection_and_error_abort(self, client, coll):
        coll.create_index("key", unique=True)
        coll.insert_many([{"_id": "a", "key": 1, "seq": 1}, {"_id": "b", "key": 2, "seq": 2}])
        with client.start_session() as session:
            session.start_transaction()
            image = coll.find_one_and_update(
                {},
                {"$set": {"tag": "changed"}},
                sort=[("seq", -1)],
                projection={"_id": 1, "tag": 1},
                return_document=ReturnDocument.AFTER,
                session=session,
            )
            assert image == {"_id": "b", "tag": "changed"}
            with pytest.raises(DuplicateKeyError):
                coll.find_one_and_replace({"_id": "b"}, {"key": 1}, session=session)
        assert coll.find_one({"_id": "b"}) == {"_id": "b", "key": 2, "seq": 2}

    def test_decimal_unique_index_rejects_equivalent_upsert(self, coll):
        coll.create_index("key", unique=True)
        coll.insert_one({"_id": "first", "key": Decimal128("1.00")})
        assert coll.find_one({"_id": "first"})["key"] == Decimal128("1.00")
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_update({"_id": "second"}, {"$set": {"key": 1}}, upsert=True)
        assert coll.find_one({"_id": "second"}) is None

    def test_many_distinct_id_upserts_with_owner_conflicts(self, coll):
        coll.create_index("_id", unique=True)

        def claim(i):
            item_id = str(i)
            doc = coll.find_one_and_update(
                {"_id": item_id, "owner": "alice"},
                {"$set": {"value": i}},
                upsert=True,
                return_document=ReturnDocument.AFTER,
            )
            with pytest.raises(DuplicateKeyError):
                coll.find_one_and_update(
                    {"_id": item_id, "owner": "bob"},
                    {"$set": {"value": -1}},
                    upsert=True,
                )
            return doc["_id"]

        with ThreadPoolExecutor(max_workers=12) as pool:
            assert set(pool.map(claim, range(1, 101))) == {str(i) for i in range(1, 101)}
        assert coll.count_documents({"owner": "alice"}) == 100

    def test_invalid_delete_projection_does_not_delete(self, coll):
        coll.insert_one({"_id": "item", "a": 1, "b": 2})
        with pytest.raises(OperationFailure):
            coll.find_one_and_delete({"_id": "item"}, {"a": 1, "b": 0})
        assert coll.find_one({"_id": "item"}) is not None

    def test_sorted_delete_projects_correct_document(self, coll):
        coll.insert_many([{"_id": str(i), "seq": i} for i in (1, 3, 2)])
        assert coll.find_one_and_delete({}, {"_id": 1}, sort=[("seq", -1)]) == {"_id": "3"}
        assert {doc["_id"] for doc in coll.find({})} == {"1", "2"}

    def test_concurrent_delete_returns_document_once(self, coll):
        coll.insert_one({"_id": "item", "owner": "alice"})
        barrier = threading.Barrier(8)

        def delete(_):
            barrier.wait()
            return coll.find_one_and_delete({"_id": "item", "owner": "alice"}, {"_id": 1})

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(delete, range(8)))
        assert results.count({"_id": "item"}) == 1
        assert results.count(None) == 7

    def test_find_one_and_delete_projection(self, coll):
        coll.insert_one({"_id": "item", "owner": "alice", "value": 1})
        assert coll.find_one_and_delete({"_id": "item", "owner": "bob"}, {"_id": 1}) is None
        assert coll.find_one_and_delete({"_id": "item", "owner": "alice"}, {"_id": 1}) == {
            "_id": "item"
        }
        assert coll.find_one({"_id": "item"}) is None

    def test_unique_index_numeric_equivalence_on_upsert(self, coll):
        coll.create_index("key", unique=True)
        coll.insert_one({"_id": "first", "key": 1})
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_update({"_id": "second"}, {"$set": {"key": Int64(1)}}, upsert=True)
        assert coll.find_one({"_id": "second"}) is None

    def test_unique_index_storage_collision_preserves_entries(self, coll):
        coll.create_index("key", unique=True)
        coll.insert_one({"_id": "c", "key": "ab"})
        coll.find_one_and_update({"_id": "bc", "key": "a"}, {"$set": {"value": 1}}, upsert=True)
        assert list(coll.find({"key": "ab"})) == [{"_id": "c", "key": "ab"}]
        assert [doc["_id"] for doc in coll.find({"key": "a"})] == ["bc"]
        with pytest.raises(DuplicateKeyError):
            coll.insert_one({"_id": "duplicate", "key": "a"})
        coll.delete_one({"_id": "c"})
        assert [doc["_id"] for doc in coll.find({"key": "a"})] == ["bc"]

    @pytest.mark.parametrize("ids", [("longer", "long"), ("long", "longer"), ("value", "")])
    def test_unique_index_upsert_distinct_prefix_ids(self, coll, ids):
        coll.create_index("_id", unique=True)
        for item_id in ids:
            assert (
                coll.find_one_and_update(
                    {"_id": item_id, "owner": "alice"},
                    {"$set": {"value": item_id}},
                    upsert=True,
                    return_document=ReturnDocument.AFTER,
                )["_id"]
                == item_id
            )
        for item_id in ids:
            with pytest.raises(DuplicateKeyError):
                coll.find_one_and_update(
                    {"_id": item_id, "owner": "bob"},
                    {"$set": {"value": "changed"}},
                    upsert=True,
                )
        assert {doc["_id"] for doc in coll.find({})} == set(ids)

    def test_find_one_and_update(self, coll):
        coll.insert_one({"name": "test", "v": 1})
        doc = coll.find_one_and_update({"name": "test"}, {"$set": {"v": 42}}, return_document=True)
        assert doc["v"] == 42

    def test_atomic_upsert_and_owner_conflict(self, coll):
        query = {"_id": "shared", "owner": "alice"}
        update = {"$inc": {"n": 1}, "$setOnInsert": {"created": True}}
        assert coll.find_one_and_update(query, update, upsert=True) is None
        assert coll.find_one_and_update(
            query,
            update,
            upsert=True,
            projection={"_id": 0, "n": 1, "created": 1},
            return_document=ReturnDocument.AFTER,
        ) == {"n": 2, "created": True}
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_update(
                {"_id": "shared", "owner": "bob"}, {"$set": {"n": 99}}, upsert=True
            )
        assert coll.find_one({"_id": "shared"})["n"] == 2

    def test_concurrent_atomic_upserts(self, coll):
        barrier = threading.Barrier(8)

        def increment(_):
            barrier.wait()
            return coll.find_one_and_update(
                {"_id": "counter"},
                {"$inc": {"n": 1}},
                upsert=True,
                return_document=ReturnDocument.AFTER,
            )["n"]

        with ThreadPoolExecutor(max_workers=8) as pool:
            assert sorted(pool.map(increment, range(8))) == list(range(1, 9))
        assert coll.count_documents({}) == 1

    def test_update_one_upsert(self, coll):
        query = {"_id": "item", "owner": "alice"}
        update = {"$inc": {"n": 1}, "$setOnInsert": {"created": True}}
        result = coll.update_one(query, update, upsert=True)
        assert result.upserted_id == "item"
        result = coll.update_one(query, update, upsert=True)
        assert result.matched_count == 1 and result.modified_count == 1
        assert coll.find_one(query)["n"] == 2
        with pytest.raises(DuplicateKeyError):
            coll.update_one({"_id": "item", "owner": "bob"}, update, upsert=True)

    def test_update_many_and_replace_one_upserts(self, coll):
        created = coll.update_many(
            {"_id": "many"}, {"$inc": {"n": 1}, "$setOnInsert": {"created": True}}, upsert=True
        )
        assert created.upserted_id == "many"
        assert coll.find_one({"_id": "many"})["created"] is True
        replaced = coll.replace_one({"_id": "replacement"}, {"value": 1}, upsert=True)
        assert replaced.upserted_id == "replacement"
        assert coll.find_one({"_id": "replacement"}) == {"_id": "replacement", "value": 1}
        assert (
            coll.replace_one({"_id": "replacement"}, {"value": 1}, upsert=True).modified_count == 0
        )

    def test_replacement_upserts_preserve_identifier_and_owner(self, coll):
        assert coll.find_one_and_replace(
            {"_id": "item", "owner": "alice"},
            {"owner": "alice", "n": 1},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        ) == {"_id": "item", "owner": "alice", "n": 1}
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_replace(
                {"_id": "item", "owner": "bob"},
                {"owner": "bob"},
                upsert=True,
            )
        assert coll.find_one({"_id": "item"})["owner"] == "alice"

    def test_concurrent_replacement_upsert_owner_claim(self, coll):
        barrier = threading.Barrier(2)

        def claim(owner):
            barrier.wait()
            try:
                return coll.find_one_and_replace(
                    {"_id": "shared", "owner": owner},
                    {"owner": owner},
                    upsert=True,
                    return_document=ReturnDocument.AFTER,
                )
            except DuplicateKeyError:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(claim, ["alice", "bob"]))
        assert sum(result is not None for result in results) == 1
        assert coll.count_documents({}) == 1
        assert coll.find_one({"_id": "shared"})["owner"] == next(
            result["owner"] for result in results if result is not None
        )

    def test_replacement_unique_index_failure_rolls_back(self, coll):
        coll.create_index("email", unique=True)
        coll.insert_many([{"_id": "a", "email": "a"}, {"_id": "b", "email": "b"}])
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_replace({"_id": "a"}, {"email": "b"})
        assert coll.find_one({"_id": "a"})["email"] == "a"

    def test_find_one_and_replace(self, coll):
        coll.insert_one({"name": "old", "val": 1})
        doc = coll.find_one_and_replace(
            {"name": "old"}, {"name": "new", "val": 99}, return_document=True
        )
        assert doc["name"] == "new"
        assert doc["val"] == 99

    def test_find_one_and_delete(self, coll):
        coll.insert_one({"x": 1})
        doc = coll.find_one_and_delete({"x": 1})
        assert doc["x"] == 1
        assert coll.count_documents({}) == 0


class TestPymongoAggregation:
    def test_aggregate_pipeline(self, coll):
        coll.insert_many(
            [
                {"dept": "eng", "sal": 100},
                {"dept": "eng", "sal": 200},
                {"dept": "hr", "sal": 150},
            ]
        )
        result = list(
            coll.aggregate(
                [
                    {"$match": {"dept": "eng"}},
                    {"$group": {"_id": "$dept", "total": {"$sum": "$sal"}}},
                ]
            )
        )
        assert len(result) == 1
        assert result[0]["total"] == 300


class TestPymongoIndexes:
    def test_create_and_list_indexes(self, coll):
        coll.create_index([("name", 1)], name="name_1")
        indexes = list(coll.list_indexes())
        names = [idx["name"] for idx in indexes]
        assert "_id_" in names
        assert "name_1" in names

    def test_drop_index(self, coll):
        coll.create_index([("x", 1)], name="x_1")
        coll.drop_index("x_1")
        names = [idx["name"] for idx in coll.list_indexes()]
        assert "x_1" not in names


class TestPymongoAdmin:
    def test_ping(self, client):
        resp = client.admin.command("ping")
        assert resp.get("ok") == 1.0

    def test_list_databases(self, client):
        client["somedb"]["somecoll"].insert_one({"x": 1})
        dbs = client.list_database_names()
        assert isinstance(dbs, list)

    def test_drop_database(self, client):
        db = client["todrop"]
        db["c1"].insert_one({"x": 1})
        client.drop_database("todrop")

    def test_drop_collection(self, db):
        db["dropcol"].insert_one({"y": 1})
        db.drop_collection("dropcol")

    def test_build_info(self, client):
        resp = client.admin.command("buildInfo")
        assert resp["ok"] == 1.0
        assert "version" in resp

    def test_server_status(self, client):
        resp = client.admin.command("serverStatus")
        assert resp["ok"] == 1.0
        assert "uptime" in resp


class TestPymongoErrors:
    def test_duplicate_key_error(self, coll):
        coll.create_index([("uid", 1)], unique=True, name="uid_uniq")
        coll.insert_one({"uid": "abc"})
        with pytest.raises(DuplicateKeyError):
            coll.insert_one({"uid": "abc"})


class TestPymongoConcurrent:
    def test_concurrent_connections(self, wire_env):
        """Multiple pymongo clients can connect and operate simultaneously."""
        server, port = wire_env
        uri = f"mongodb://127.0.0.1:{port}/?directConnection=true"
        results = []
        errors = []

        def worker(n):
            try:
                c = PyMongoClient(uri, serverSelectionTimeoutMS=5000)
                db = c["conctest"]
                coll = db[f"coll_{n}"]
                coll.insert_one({"worker": n})
                count = coll.count_documents({})
                results.append(count)
                c.close()
            except (ConnectionFailure, OperationFailure, ServerSelectionTimeoutError, OSError) as e:
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        assert not errors, f"Concurrent errors: {errors}"
        assert len(results) == 5
        assert all(r >= 1 for r in results)
