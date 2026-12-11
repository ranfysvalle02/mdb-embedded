"""Push mixin: local-to-Atlas replication path."""

from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from .._types import Document, Predicate
from .conflict import SyncOverflowError, _is_commutative_op

try:
    from pymongo import DeleteOne, InsertOne, UpdateOne
    from pymongo.errors import BulkWriteError, PyMongoError
except ImportError:
    UpdateOne = DeleteOne = InsertOne = None  # type: ignore[misc, assignment]

    class BulkWriteError(Exception):  # type: ignore[no-redef]
        pass

    class PyMongoError(Exception):  # type: ignore[no-redef]
        pass


from smongo._smongo_core import to_pymongo as _to_pymongo

log = logging.getLogger("smongo.sync")


class _PushMixin:
    """Mixin providing push (local -> Atlas) replication for the SyncManager."""

    def _push(self) -> None:
        with self._push_lock:
            self._push_locked()

    def _push_locked(self) -> None:
        if self._dlq_count():
            raise RuntimeError(
                "Push blocked: inspect and resolve existing dead-letter entries first"
            )

        batch_size: int = self._config["batch_size"]
        concurrency = int(self._config.get("push_concurrency", 4))

        namespaces = list(self._tracked.items())
        if not namespaces:
            return

        if concurrency <= 1 or len(namespaces) <= 1:
            for ns, (local_coll, remote_coll, ns_filter) in namespaces:
                self._push_namespace(ns, local_coll, remote_coll, ns_filter, batch_size)
        else:
            with ThreadPoolExecutor(max_workers=min(concurrency, len(namespaces))) as pool:
                futures = {
                    pool.submit(self._push_namespace, ns, lc, rc, nf, batch_size): ns
                    for ns, (lc, rc, nf) in namespaces
                }
                for fut in as_completed(futures):
                    ns_name = futures[fut]
                    try:
                        fut.result()
                    except Exception as exc:
                        raise RuntimeError(f"Push failed for namespace {ns_name}: {exc}") from exc

        with self._lock:
            self._pending_count = 0

    def _push_namespace(
        self,
        ns: str,
        local_coll: Any,
        remote_coll: Any,
        ns_filter: Predicate | None,
        batch_size: int,
    ) -> None:
        """Push pending oplog entries for a single namespace to the remote."""
        inflight_key = f"push_inflight:{ns}"
        inflight = self._get_checkpoint(inflight_key)
        if inflight is not None:
            raise RuntimeError(
                f"Push blocked for {ns}: operation {inflight} has an uncertain remote outcome; "
                "inspect the remote and resolve the in-flight operation explicitly"
            )
        checkpoint = self._get_checkpoint(f"push:{ns}")
        reader = local_coll.get_oplog_reader()

        if checkpoint is not None:
            oldest = reader.oldest_key()
            if oldest is None or checkpoint < oldest:
                log.error(
                    "Oplog overflow for %s: checkpoint %s is older than oldest key %s",
                    ns,
                    checkpoint,
                    oldest,
                )
                self._handle_oplog_overflow(ns, local_coll, remote_coll)
                return

        entries = reader.read_from(checkpoint, skip_internal=True)

        if not entries:
            self._push_index_defs(ns, local_coll, remote_coll)
            return

        safe_key: str | None = None
        ns_pushed = 0

        for key, entry in entries:
            op = entry["op"]
            doc_id = entry["doc_id"]
            payload = entry.get("payload")
            changed_fields = entry.get("changed_fields") or []

            has_filter = ns_filter or self._active_sync_filter
            if has_filter and payload and op in ("insert", "update", "delete"):
                filter_doc = payload
                if op == "update":
                    try:
                        filter_doc = local_coll.get_by_id(doc_id) or payload
                    except (KeyError, TypeError, RuntimeError):
                        filter_doc = payload
                if ns_filter:
                    try:
                        if not ns_filter(filter_doc):
                            self._set_checkpoint(f"push:{ns}", key)
                            safe_key = key
                            continue
                    except (KeyError, TypeError) as exc:
                        raise RuntimeError(
                            f"Sync filter failed for {ns} document {doc_id}"
                        ) from exc
                if not self._doc_passes_sync_filter(filter_doc):
                    self._set_checkpoint(f"push:{ns}", key)
                    safe_key = key
                    continue

            remote_op: Any = None
            if op == "insert":
                doc = _to_pymongo(dict(payload))
                doc["_lastModified"] = entry["ts"]
                remote_op = InsertOne(doc)
            elif op == "update":
                update_spec = _to_pymongo(dict(payload))
                if "$set" not in update_spec:
                    update_spec["$set"] = {}
                update_spec["$set"]["_lastModified"] = entry["ts"]
                remote_op = UpdateOne({"_id": _to_pymongo(doc_id)}, update_spec, upsert=True)
                field_key = (ns, str(doc_id))
                with self._lock:
                    self._local_field_history[field_key] = set(changed_fields)
                    cum = self._cumulative_field_history.get(field_key, set())
                    cum.update(changed_fields)
                    self._cumulative_field_history[field_key] = cum
                    if _is_commutative_op(payload):
                        self._local_update_specs[field_key] = dict(payload)
            elif op == "delete":
                remote_op = DeleteOne({"_id": _to_pymongo(doc_id)})
                self._tombstones.mark_deleted(doc_id, namespace=ns)
            elif op not in ("index_create", "index_drop"):
                raise RuntimeError(f"Unsupported oplog operation {op!r} in {ns}")

            self._set_checkpoint(inflight_key, key)
            if remote_op is not None:
                n_ok = self._flush_bulk(
                    remote_coll,
                    [remote_op],
                    ns=ns,
                    op_entries=[{**entry, "_oplog_key": key}],
                )
                if n_ok != 1:
                    raise RuntimeError(f"Push failed for {ns} at {key}; operation requires review")
                with self._lock:
                    self._pushed_count += 1
                ns_pushed += 1
            elif op == "index_create":
                idx_keys = list(payload.get("keys", {}).items())
                idx_kwargs = self._extract_index_options(payload)
                remote_coll.create_index(idx_keys, **idx_kwargs)
            else:
                remote_coll.drop_index(doc_id)

            with self._ck_lock:
                self._rust.sync_complete_push(self._ck_uri, f"push:{ns}", inflight_key, key)
            safe_key = key

        if safe_key:
            if self._config.get("oplog_auto_compact", True):
                self._atomic_checkpoint_and_compact(ns, safe_key, local_coll._oplog_w.oplog_uri)

        self._push_index_defs(ns, local_coll, remote_coll)

        with self._lock:
            stats = self._ensure_ns_stats(ns)
            stats["last_push_ts"] = time.time()
            stats["last_push_count"] = ns_pushed

    @staticmethod
    def _extract_index_options(idx: dict[str, Any]) -> dict[str, Any]:
        """Build a kwargs dict from an index definition, forwarding all known options."""
        idx = {**idx.get("options", {}), **idx}
        kwargs: dict[str, Any] = {}
        name = idx.get("name", "")
        if name:
            kwargs["name"] = name
        if idx.get("unique"):
            kwargs["unique"] = True
        if idx.get("sparse"):
            kwargs["sparse"] = True
        if idx.get("background"):
            kwargs["background"] = True
        eas = idx.get("expireAfterSeconds", idx.get("expire_after_seconds"))
        if eas is not None:
            kwargs["expireAfterSeconds"] = int(eas)
        pfe = idx.get("partialFilterExpression", idx.get("partial_filter_expression"))
        if pfe is not None:
            kwargs["partialFilterExpression"] = pfe
        collation = idx.get("collation")
        if collation is not None:
            kwargs["collation"] = collation
        idx_type = idx.get("type") or idx.get("index_type")
        if idx_type is not None:
            kwargs["type"] = idx_type
        weights = idx.get("weights")
        if weights is not None:
            kwargs["weights"] = weights
        vs = idx.get("vectorSearchOptions") or idx.get("vector_options")
        if vs is not None:
            kwargs["vectorSearchOptions"] = vs
        prefix_len = idx.get("prefixLength")
        if prefix_len is not None:
            kwargs["prefixLength"] = prefix_len
        return kwargs

    def _push_index_defs(self, ns: str, local_coll: Any, remote_coll: Any) -> None:
        """Create missing local indexes remotely without deleting remote-only indexes."""
        try:
            remote_indexes = list(remote_coll.list_indexes())
        except PyMongoError as exc:
            if getattr(exc, "code", None) == 26:
                remote_indexes = []
            else:
                log.warning("Failed to list remote indexes for %s: %s", ns, exc)
                raise
        except (AttributeError, TypeError, RuntimeError) as exc:
            log.warning("Failed to list remote indexes for %s: %s", ns, exc)
            raise

        local_indexes = local_coll.list_indexes()

        local_hash = self._compute_index_hash(local_indexes)
        remote_hash = self._compute_index_hash(remote_indexes)
        cache_key = f"push:{ns}"
        with self._lock:
            if local_hash == remote_hash and self._index_hash_cache.get(cache_key) == local_hash:
                return
            self._index_hash_cache[cache_key] = local_hash

        remote_names = {idx.get("name", "") for idx in remote_indexes}

        for idx in local_indexes:
            name = idx.get("name", "")
            if name == "_id_" or name in remote_names:
                continue
            keys = list(idx.get("keys", idx.get("key", {})).items())
            if keys:
                try:
                    kwargs = self._extract_index_options(idx)
                    remote_coll.create_index(keys, **kwargs)
                except (PyMongoError, AttributeError, TypeError, RuntimeError) as exc:
                    log.warning("Failed to push index %s on %s: %s", name, ns, exc)
                    raise

    def _atomic_checkpoint_and_compact(self, ns: str, safe_key: str, oplog_uri: str) -> None:
        """Atomically update the push checkpoint and truncate the oplog (redb single transaction)."""
        with self._ck_lock:
            self._rust.sync_atomic_checkpoint_truncate(
                self._ck_uri,
                f"push:{ns}",
                safe_key,
                oplog_uri,
                safe_key,
            )

    _SCHEMA_VALIDATION_ERROR_CODE = 121

    def _flush_bulk(
        self,
        remote_coll: Any,
        ops: list[Any],
        *,
        ns: str = "",
        op_entries: list[Document] | None = None,
        local_coll: Any = None,
    ) -> int:
        """Flush a batch of operations to remote.

        Returns the number of successfully written ops (``len(ops)`` on full
        success, 0..n on partial ``BulkWriteError``, ``-1`` on total network
        or server failure).  Failed ops are enqueued into the dead-letter
        queue when *op_entries* is provided. Schema validation failures
        (code 121) are marked as permanently failed without changing local data.
        """
        try:
            remote_coll.bulk_write(ops, ordered=False)
            return len(ops)
        except BulkWriteError as bwe:
            details = bwe.details or {}
            write_errors = details.get("writeErrors", [])
            n_failed = len(write_errors)
            n_ok = (
                max(0, len(ops) - n_failed)
                if write_errors and not details.get("writeConcernErrors")
                else 0
            )
            for err in write_errors:
                idx = err.get("index")
                code = err.get("code")
                errmsg = err.get("errmsg", "")
                log.warning(
                    "Sync bulk_write error: op_index=%s code=%s msg=%s",
                    idx,
                    code,
                    errmsg,
                )
                if op_entries and idx is not None and idx < len(op_entries):
                    is_schema = code == self._SCHEMA_VALIDATION_ERROR_CODE
                    self._dlq_enqueue(
                        ns,
                        op_entries[idx],
                        code,
                        errmsg,
                        permanently_failed=is_schema,
                    )
                    if is_schema:
                        self._handle_schema_rejection(ns, op_entries[idx], errmsg)
            log.warning("Bulk write partial failure: %d/%d ops succeeded", n_ok, len(ops))
            return n_ok
        except (PyMongoError, OSError) as exc:
            log.error("Bulk write total failure for %s: %s", ns, exc)
            if op_entries:
                for entry in op_entries:
                    self._dlq_enqueue(ns, entry, -1, str(exc))
            return -1

    def _handle_schema_rejection(
        self,
        ns: str,
        entry: Document,
        errmsg: str,
    ) -> None:
        """Record a server-side schema rejection without changing local data."""
        with self._lock:
            self._schema_rejection_count += 1
        log.warning("Schema rejection for %s _id=%s: %s", ns, entry.get("doc_id"), errmsg)

    def _handle_oplog_overflow(self, ns: str, local_coll: Any, remote_coll: Any) -> None:
        """Handle the case where the oplog has been truncated past the push checkpoint."""
        strategy = self._config.get("overflow_strategy", "error")
        if strategy == "error":
            raise SyncOverflowError(
                f"Oplog overflow for {ns}: checkpoint references truncated entries. "
                "Set overflow_strategy='server_wins' to auto-recover."
            )
        if strategy == "server_wins":
            self._force_full_resync(ns, local_coll, remote_coll, winner="server")
            return
        raise ValueError(f"Unknown overflow_strategy: {strategy!r}")
