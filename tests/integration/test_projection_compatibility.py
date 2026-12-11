"""Compare embedded behavior and documented alternatives with disposable MongoDB."""

import gc
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from smongo import MongoClient

pytestmark = pytest.mark.integration


def test_projection_matches_mongodb_after_restart(tmp_path, remote_client, db_name):
    uri = f"local://{tmp_path / 'store'}"
    remote = remote_client[db_name]["items"]
    docs = [
        {"_id": "a", "owner": "alice", "outer": {"x": 1, "y": 2}, "items": [{"x": 3, "y": 4}]},
        {"_id": "b", "owner": "alice", "outer": {"x": 5, "y": 6}, "items": [{"x": 7, "y": 8}]},
    ]
    remote.insert_many(docs)
    client = MongoClient(uri)
    coll = client[db_name]["items"]
    coll.insert_many(docs)
    client.close()
    del coll, client
    gc.collect()

    client = MongoClient(uri)
    try:
        coll = client[db_name]["items"]
        for projection in (
            {"_id": 0},
            {"_id": 1},
            {"owner": 1, "_id": 0},
            {"outer.x": 1, "items.x": 1},
            {"outer.y": 0, "items.y": 0, "_id": 0},
        ):
            expected = sorted(remote.find({"owner": "alice"}, projection), key=str)
            actual = sorted(coll.find({"owner": "alice"}, projection), key=str)
            assert actual == expected
    finally:
        client.close()


def test_documented_ownership_upsert_is_atomic(remote_client, db_name):
    remote = remote_client[db_name]["items"]
    barrier = threading.Barrier(2)

    def claim(owner):
        barrier.wait()
        try:
            return remote.find_one_and_update(
                {"_id": "shared", "owner_id": owner},
                {"$set": {"value": owner}, "$setOnInsert": {"owner_id": owner}},
                upsert=True,
                projection={"owner_id": 1, "value": 1},
                return_document=ReturnDocument.AFTER,
            )
        except DuplicateKeyError:
            return None

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(claim, ("alice", "bob")))
    winners = [doc for doc in results if doc is not None]
    assert len(winners) == 1
    assert winners[0]["owner_id"] == winners[0]["value"]
    assert remote.find_one({"_id": "shared"})["owner_id"] == winners[0]["owner_id"]
