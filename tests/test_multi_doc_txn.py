"""Tests for multi-document transactions on RedbLocalClient (engine wire_txn_*)."""

from __future__ import annotations

import pytest
from bson import Decimal128

from smongo._smongo_core import DuplicateKeyError, RedbLocalClient
from smongo.storage.transaction import TransactionSession, _txn_state, get_active_txn_session


@pytest.fixture
def client(tmp_path):
    c = RedbLocalClient(str(tmp_path / "txndb"))
    yield c
    _txn_state.session = None
    c.close()


@pytest.fixture
def db(client):
    return client.get_db("txntest")


# ── TransactionSession unit tests ────────────────────────────────────


class TestTransactionSession:
    def test_close_aborts_active_transaction(self, client, db, tmp_path):
        coll = db.collection("close_abort")
        client.wire_txn_begin()
        coll.insert_one({"_id": "uncommitted"})
        client.close()
        with pytest.raises(RuntimeError, match="client closed"):
            coll.find_one({"_id": "uncommitted"})
        reopened = RedbLocalClient(str(tmp_path / "txndb"))
        try:
            assert (
                reopened.get_db("txntest")
                .collection("close_abort")
                .find_one({"_id": "uncommitted"})
                is None
            )
        finally:
            reopened.close()

    def test_activate_deactivate(self, client):
        txn = TransactionSession(client)
        assert get_active_txn_session() is None
        txn.activate()
        assert get_active_txn_session() is client
        txn.deactivate()
        assert get_active_txn_session() is None
        txn.rollback()

    def test_commit(self, client, db):
        coll = db.collection("c1")
        txn = TransactionSession(client)
        txn.activate()
        coll.insert_one({"_id": "a", "v": 1})
        txn.commit()
        assert get_active_txn_session() is None
        assert coll.get_by_id("a") is not None

    def test_rollback(self, client, db):
        coll = db.collection("c2")
        coll.insert_one({"_id": "pre", "v": 0})

        txn = TransactionSession(client)
        txn.activate()
        coll.insert_one({"_id": "gone", "v": 99})
        txn.rollback()

        assert get_active_txn_session() is None
        assert coll.get_by_id("gone") is None
        assert coll.get_by_id("pre") is not None


# ── Atomicity tests ──────────────────────────────────────────────────


class TestAtomicity:
    def test_find_one_and_replace_transaction_rollback(self, client, db):
        coll = db.collection("replacement")
        coll.insert_one({"_id": "item", "value": "original"})
        txn = TransactionSession(client)
        txn.activate()
        assert coll.find_one_and_replace({"_id": "item"}, {"value": "changed"}) == {
            "_id": "item",
            "value": "original",
        }
        assert coll.find_one({"_id": "item"})["value"] == "changed"
        txn.rollback()
        assert coll.find_one({"_id": "item"})["value"] == "original"

    def test_find_and_modify_transaction_upserts_and_duplicate_failure(self, client, db):
        coll = db.collection("modify_transaction")
        coll.create_index("key", unique=True)
        coll.insert_one({"_id": "existing", "key": 1})
        txn = TransactionSession(client)
        txn.activate()
        assert coll.find_one_and_update(
            {"_id": "new", "owner": "alice"},
            {"$set": {"key": 2}, "$setOnInsert": {"created": True}},
            upsert=True,
            return_document="after",
            projection={"_id": 1, "created": 1},
        ) == {"_id": "new", "created": True}
        with pytest.raises(DuplicateKeyError):
            coll.find_one_and_replace({"_id": "new"}, {"key": 1})
        assert coll.find_one({"_id": "new"})["key"] == 2
        assert coll.find_one_and_replace({"_id": "new"}, {"key": 3}, return_document="after") == {
            "_id": "new",
            "key": 3,
        }
        txn.commit()
        assert [doc["_id"] for doc in coll.find({"key": 3})] == ["new"]
        assert coll.find({"key": 2}) == []
        assert [doc["_id"] for doc in coll.find({"key": 1})] == ["existing"]

    def test_find_one_and_delete_projection_rollback(self, client, db):
        coll = db.collection("projected_delete")
        coll.insert_one({"_id": "item", "owner": "alice"})
        txn = TransactionSession(client)
        txn.activate()
        assert coll.find_one_and_delete({"_id": "item"}, projection={"_id": 1}) == {"_id": "item"}
        assert coll.find_one({"_id": "item"}) is None
        txn.rollback()
        assert coll.find_one({"_id": "item"})["owner"] == "alice"

    def test_find_one_and_delete_sorted_transaction_uses_pending_writes(self, client, db):
        coll = db.collection("sorted_delete")
        coll.insert_one({"_id": "first", "score": 1})
        txn = TransactionSession(client)
        txn.activate()
        coll.insert_one({"_id": "second", "score": 3})
        coll.insert_one({"_id": "third", "score": 2})
        assert coll.find_one_and_delete({}, projection={"_id": 1}, sort={"score": -1}) == {
            "_id": "second"
        }
        txn.rollback()
        assert coll.find_one({"_id": "first"})["score"] == 1
        assert coll.find_one({"_id": "second"}) is None

    def test_find_one_and_delete_sorted_transaction_commit_and_errors(self, client, db):
        coll = db.collection("sorted_delete_commit")
        coll.insert_many(
            [
                {"_id": "first", "owner": "alice", "score": 1},
                {"_id": "second", "owner": "alice", "score": 3},
                {"_id": "other", "owner": "bob", "score": 4},
            ]
        )
        txn = TransactionSession(client)
        txn.activate()
        with pytest.raises(RuntimeError, match="projection"):
            coll.find_one_and_delete(
                {"owner": "alice"}, projection={"owner": 1, "score": 0}, sort={"score": -1}
            )
        assert coll.find_one_and_delete({"owner": "nobody"}, sort={"score": -1}) is None
        assert coll.find_one_and_delete(
            {"owner": "alice"}, projection={"score": 0}, sort={"score": -1}
        ) == {"_id": "second", "owner": "alice"}
        txn.commit()
        assert coll.find_one({"_id": "second"}) is None
        assert coll.find_one({"_id": "first"}) is not None
        assert coll.find_one({"_id": "other"}) is not None

    def test_decimal128_native_round_trip_including_transaction(self, client, db):
        coll = db.collection("decimal_round_trip")
        values = [Decimal128("1.00"), Decimal128("-0"), Decimal128("NaN"), Decimal128("Infinity")]
        coll.insert_one({"_id": "item", "values": values})
        assert [v.bid for v in coll.get_by_id("item")["values"]] == [v.bid for v in values]
        txn = TransactionSession(client)
        txn.activate()
        image = coll.find_one_and_delete({"_id": "item"})
        assert [v.bid for v in image["values"]] == [v.bid for v in values]
        txn.rollback()
        assert [v.bid for v in coll.get_by_id("item")["values"]] == [v.bid for v in values]

    @pytest.mark.parametrize(
        "first,second",
        [(Decimal128("1.00"), 1), ({"nested": [Decimal128("1.00")]}, {"nested": [1]})],
    )
    def test_decimal128_unique_index_checks_pending_transaction_writes(
        self, client, db, first, second
    ):
        coll = db.collection("decimal_unique")
        coll.create_index("key", unique=True)
        txn = TransactionSession(client)
        txn.activate()
        coll.insert_one({"_id": "first", "key": first})
        with pytest.raises(DuplicateKeyError, match="duplicate key"):
            coll.insert_one({"_id": "second", "key": second})
        txn.rollback()
        assert coll.find_one({"_id": "first"}) is None
        assert coll.find_one({"_id": "second"}) is None

    def test_index_storage_collision_with_pending_writes(self, client, db):
        coll = db.collection("collision")
        coll.create_index("key", unique=True)
        txn = TransactionSession(client)
        txn.activate()
        coll.insert_one({"_id": "c", "key": "ab"})
        coll.insert_one({"_id": "bc", "key": "a"})
        txn.commit()
        assert [doc["_id"] for doc in coll.find({"key": "ab"})] == ["c"]
        assert [doc["_id"] for doc in coll.find({"key": "a"})] == ["bc"]

    def test_failed_unique_update_does_not_corrupt_transaction_indexes(self, client, db):
        coll = db.collection("failed_unique_update")
        coll.create_index("a", unique=True)
        coll.create_index("b", unique=True)
        coll.insert_one({"_id": "one", "a": 1, "b": 1})
        coll.insert_one({"_id": "two", "a": 2, "b": 2})
        txn = TransactionSession(client)
        txn.activate()
        coll.insert_one({"_id": "three", "a": 4, "b": 4})
        with pytest.raises(DuplicateKeyError):
            coll.update_one({"_id": "two"}, {"$set": {"a": 3, "b": 1}})
        with pytest.raises(DuplicateKeyError):
            coll.insert_one({"_id": "bad", "a": 5, "b": 1})
        with pytest.raises(DuplicateKeyError):
            coll.insert_many(
                [{"_id": "batch", "a": 6, "b": 6}, {"_id": "duplicate", "a": 7, "b": 1}]
            )
        txn.commit()
        assert [doc["_id"] for doc in coll.find({"a": 2})] == ["two"]
        assert [doc["_id"] for doc in coll.find({"b": 2})] == ["two"]
        assert coll.find({"a": 3}) == []
        assert [doc["_id"] for doc in coll.find({"a": 4})] == ["three"]
        assert coll.find_one({"_id": "batch"}) is None
        coll.insert_one({"_id": "good", "a": 5, "b": 5})
        assert [doc["_id"] for doc in coll.find({"a": 5})] == ["good"]

    def test_abort_multi_collection_insert(self, client, db):
        """Start txn, insert into 2 collections, abort -> both empty."""
        coll_a = db.collection("atom_a")
        coll_b = db.collection("atom_b")

        txn = TransactionSession(client)
        txn.activate()
        coll_a.insert_one({"_id": "xa", "v": 1})
        coll_b.insert_one({"_id": "xb", "v": 2})
        txn.rollback()

        assert coll_a.get_by_id("xa") is None
        assert coll_b.get_by_id("xb") is None

    def test_commit_multi_collection_insert(self, client, db):
        """Start txn, insert into 2 collections, commit -> both present."""
        coll_a = db.collection("atom_ca")
        coll_b = db.collection("atom_cb")

        txn = TransactionSession(client)
        txn.activate()
        coll_a.insert_one({"_id": "ya", "v": 10})
        coll_b.insert_one({"_id": "yb", "v": 20})
        txn.commit()

        assert coll_a.get_by_id("ya")["v"] == 10
        assert coll_b.get_by_id("yb")["v"] == 20


# ── Rollback restores original values ────────────────────────────────


class TestRollback:
    def test_rollback_update(self, client, db):
        coll = db.collection("rb_upd")
        coll.insert_one({"_id": "u1", "v": 100})

        txn = TransactionSession(client)
        txn.activate()
        coll.update_one({"_id": "u1"}, {"$set": {"v": 999}})
        txn.rollback()

        doc = coll.get_by_id("u1")
        assert doc["v"] == 100

    def test_rollback_delete(self, client, db):
        coll = db.collection("rb_del")
        coll.insert_one({"_id": "d1", "v": 42})

        txn = TransactionSession(client)
        txn.activate()
        coll.delete_one({"_id": "d1"})
        txn.rollback()

        assert coll.get_by_id("d1") is not None


# ── Cross-collection atomic ops ──────────────────────────────────────


class TestCrossCollection:
    def test_insert_and_delete_across_collections(self, client, db):
        """Insert in A, delete from B in a single txn, then commit."""
        coll_a = db.collection("cross_a")
        coll_b = db.collection("cross_b")
        coll_b.insert_one({"_id": "b1", "v": 1})

        txn = TransactionSession(client)
        txn.activate()
        coll_a.insert_one({"_id": "a1", "v": 2})
        coll_b.delete_one({"_id": "b1"})
        txn.commit()

        assert coll_a.get_by_id("a1") is not None
        assert coll_b.get_by_id("b1") is None

    def test_cross_collection_abort(self, client, db):
        coll_a = db.collection("cross_abort_a")
        coll_b = db.collection("cross_abort_b")
        coll_b.insert_one({"_id": "bk", "v": 1})

        txn = TransactionSession(client)
        txn.activate()
        coll_a.insert_one({"_id": "ak", "v": 2})
        coll_b.delete_one({"_id": "bk"})
        txn.rollback()

        assert coll_a.get_by_id("ak") is None
        assert coll_b.get_by_id("bk") is not None


# ── Backward compatibility ───────────────────────────────────────────


class TestBackwardCompat:
    def test_non_transactional_writes_still_work(self, client, db):
        """Without an active TransactionSession, writes auto-commit as before."""
        coll = db.collection("compat")
        coll.insert_one({"_id": "z1", "v": 1})
        assert coll.get_by_id("z1") is not None

    def test_find_works_without_txn(self, client, db):
        coll = db.collection("compat_find")
        coll.insert_many([{"_id": f"f{i}", "v": i} for i in range(5)])
        assert len(coll.find({})) == 5

    def test_update_works_without_txn(self, client, db):
        coll = db.collection("compat_upd")
        coll.insert_one({"_id": "u", "v": 1})
        coll.update_one({"_id": "u"}, {"$set": {"v": 2}})
        assert coll.get_by_id("u")["v"] == 2

    def test_delete_works_without_txn(self, client, db):
        coll = db.collection("compat_del")
        coll.insert_one({"_id": "d", "v": 1})
        coll.delete_one({"_id": "d"})
        assert coll.get_by_id("d") is None


# ── Isolation (basic snapshot) ───────────────────────────────────────


class TestIsolation:
    @pytest.mark.skip(
        reason="Thread-local visibility simulation cleared _txn_state but engine txn "
        "remains active on RedbLocalClient; double wire_txn_begin is invalid."
    )
    def test_uncommitted_invisible_to_other_session(self, client, db):
        """Data written in a txn is not visible to other sessions until commit."""
        coll = db.collection("iso")

        txn = TransactionSession(client)
        txn.activate()
        coll.insert_one({"_id": "inv", "v": 1})

        _txn_state.session = None
        result = coll.get_by_id("inv")
        assert result is None

        txn.activate()
        txn.commit()
        result = coll.get_by_id("inv")
        assert result is not None
