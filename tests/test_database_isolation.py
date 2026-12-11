"""Database namespace isolation for embedded and native storage."""

import gc
from concurrent.futures import ThreadPoolExecutor

from smongo import MongoClient


def test_isolation_indexes_reopen_and_drop(tmp_path):
    uri = f"local://{tmp_path / 'store'}"
    client = MongoClient(uri)
    primary = client["primary"]["items"]
    preview = client["primary_pr_2"]["items"]
    primary.insert_one({"_id": "same", "owner": "main"})
    preview.insert_one({"_id": "same", "owner": "preview"})
    primary.create_index("owner", name="main_index", unique=True)
    preview.create_index("owner", name="preview_index")
    assert primary.find_one({"_id": "same"})["owner"] == "main"
    assert preview.find_one({"_id": "same"})["owner"] == "preview"
    assert {i["name"] for i in primary.list_indexes()} == {"main_index"}
    assert {i["name"] for i in preview.list_indexes()} == {"preview_index"}
    client.close()
    del primary, preview, client
    gc.collect()

    client = MongoClient(uri)
    try:
        assert set(client.list_database_names()) == {"primary", "primary_pr_2"}
        primary = client["primary"]["items"]
        assert primary.find_one({"_id": "same"})["owner"] == "main"
        assert client["primary_pr_2"]["items"].find_one({"_id": "same"})["owner"] == "preview"
        client.drop_database("primary_pr_2")
        assert primary.find_one({"_id": "same"})["owner"] == "main"
        assert "primary_pr_2" not in client.list_database_names()
        assert {i["name"] for i in primary.list_indexes()} == {"main_index"}
        client["primary"]["other"].insert_one({"_id": 1})
        client["primary"].drop_collection("other")
        assert primary.find_one({"_id": "same"})["owner"] == "main"
    finally:
        client.close()


def test_namespace_encoding_and_concurrent_access(tmp_path):
    client = MongoClient(f"local://{tmp_path / 'store'}")
    try:
        pairs = [("a_b", "c"), ("a", "b_c"), ("a", "b.c"), ("a", "b")]

        def write(pair):
            db, collection = pair
            c = client[db][collection]
            for i in range(10):
                c.insert_one({"_id": i, "namespace": f"{db}/{collection}"})

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(write, pairs))
        for db, collection in pairs:
            coll = client[db][collection]
            assert {doc["namespace"] for doc in coll.find({})} == {f"{db}/{collection}"}
            assert len(coll.backend.get_oplog_reader().read_from(None)) == 10
    finally:
        client.close()


def test_transaction_keeps_same_collection_names_separate(tmp_path):
    client = MongoClient(f"local://{tmp_path / 'store'}")
    try:
        native = client.get_local_client()._rust_client
        left = native.get_db("left").collection("items")
        right = native.get_db("right").collection("items")
        left.create_index({"owner": 1}, {"name": "left_owner", "unique": True})
        native.wire_txn_begin()
        try:
            left.insert_one({"_id": "same", "owner": "left"})
            right.insert_one({"_id": "same", "owner": "right"})
            native.wire_txn_commit()
        except Exception:
            native.wire_txn_abort()
            raise
        assert left.find_one({"_id": "same"})["owner"] == "left"
        assert right.find_one({"_id": "same"})["owner"] == "right"
    finally:
        client.close()
