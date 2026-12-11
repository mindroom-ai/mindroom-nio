"""One SQLite transaction boundary for input, crypto and output batches."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sqlite3
import time
from collections import deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext, suppress
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from peewee import OperationalError, SqliteDatabase

from ..crypto import TrustState
from ..exceptions import LocalProtocolError
from ..store import (
    DefaultStore,
    DeviceTrustState,
    Key,
    KeyStore,
    MatrixStore,
    SqliteStore,
)
from ..store._sqlite_lease import FileLease
from ..store.database import _schema_is_current
from ._wal import (
    WAL_AUTOCHECKPOINT_FALLBACK_PAGES,
    WAL_CHECKPOINT_THRESHOLD_BYTES,
    WalCheckpointer,
    WalSyncer,
    sqlite_supports_offloop_checkpoint,
)
from .model import SyncBatch, SyncRecord, decode_records, encode_json, encode_records

logger = logging.getLogger(__name__)

_SLOW_COMMIT_SECONDS = 0.1


class _Database(SqliteDatabase):
    revoked = False
    server_version = sqlite3.sqlite_version_info
    _after_commit: Callable[[bool], None] | None = None
    _last_commit_changes = 0

    if TYPE_CHECKING:
        _timeout: float

        def _add_conn_hooks(self, connection: sqlite3.Connection) -> None: ...

    def _connect(self) -> sqlite3.Connection:
        # Peewee can select a different SQLite library. Both durable connections
        # must share the same library's in-process WAL locking.
        self._last_commit_changes = 0
        conn = sqlite3.connect(
            self.database,
            timeout=self._timeout,
            isolation_level=None,
            **self.connect_params,
        )
        try:
            self._add_conn_hooks(conn)
        except BaseException:
            conn.close()
            raise
        return conn

    def connect(self, reuse_if_open=False):
        if self.revoked:
            raise LocalProtocolError("durable store is closed")
        return super().connect(reuse_if_open)

    def commit(self) -> Any:
        result = super().commit()
        try:
            changes = self.connection().total_changes
            wrote = changes != self._last_commit_changes
            self._last_commit_changes = changes
            if (callback := self._after_commit) is not None:
                callback(wrote)
        except Exception:
            logger.warning("Durable SQLite post-commit bookkeeping failed")
        return result

    def rollback(self) -> Any:
        try:
            return super().rollback()
        finally:
            if not self.is_closed():
                # SQLite counts changes even when the transaction rolls back.
                self._last_commit_changes = self.connection().total_changes


@dataclass(slots=True)
class _LoopState:
    """Rows the sync loop polls, mirrored from the store's own connection.

    Every SQLite call releases the GIL, and an event loop that releases it
    waits for any busy thread to hand it back, so each skipped poll saves a
    wait. Only DurableStore methods write these rows.
    """

    cursor: str | None
    acked_sequence: int
    continuation: str | None
    """The retained input's encoded continuation, or None without input."""
    pending: deque[int]
    """Published batch sequences, oldest first."""


class _MatrixStore(SqliteStore):
    """Normal crypto methods bound to the already owned connection."""

    def __init__(
        self,
        database: SqliteDatabase,
        user_id: str,
        device_id: str,
        path: Path,
        pickle_key: str,
        schema_current: bool,
    ) -> None:
        self.database = database
        self._schema_current = schema_current
        super().__init__(user_id, device_id, str(path.parent), pickle_key, path.name)

    def __post_init__(self) -> None:
        self.database_path = str(Path(self.store_path) / self.database_name)
        if not self._schema_current:
            self._initialize_schema()


class DurableStore:
    """Synchronous persistence used by one durable sync session.

    Mutations other than acknowledgement require an enclosing transaction so
    they can commit with the ordinary MatrixStore's crypto changes.
    """

    def __init__(
        self,
        store_path: Path,
        *,
        user_id: str,
        device_id: str,
        consumer_id: UUID,
        database_name: str | None = None,
        pickle_key: str = "",
        source_store_class: type[MatrixStore] = SqliteStore,
    ) -> None:
        if source_store_class not in (SqliteStore, DefaultStore):
            raise LocalProtocolError(
                "durable adoption requires a built-in SQLite store"
            )
        store_path = Path(store_path)
        store_path.mkdir(parents=True, exist_ok=True)
        database_path = store_path / (database_name or f"{user_id}_{device_id}.db")
        self.path = database_path.resolve()
        self._closed = False
        self._pid = os.getpid()
        offloop_checkpoint = sqlite_supports_offloop_checkpoint(
            sqlite3.sqlite_version_info
        )
        self._checkpointer = WalCheckpointer(self.path, enabled=offloop_checkpoint)
        self._room_metadata: dict[str, str] | None = None
        self._transaction_depth = 0
        self._intent_cached = False
        self._local_intent: dict[str, Any] | None = None
        self._loop_state: _LoopState | None = None
        # An acknowledged empty batch whose deletion the next commit writes.
        self._deferred_ack: int | None = None
        # Called after a failed WAL fsync closed the store.
        self.on_failure: Callable[[], None] | None = None
        self._lease = FileLease(self.path)
        self._wal = WalSyncer(self.path, self._fsync_failed)
        self.database = _Database(
            str(self.path),
            pragmas={"foreign_keys": 1, "secure_delete": "fast"},
            timeout=5,
        )
        try:
            self.database.connect()
            tables = set(self.database.get_tables())
            if "nioingestmeta" in {table.lower() for table in tables}:
                raise LocalProtocolError(
                    "unmerged ingestion format cannot open as durable sync"
                )
            if "accounts" in tables:
                identities = self.database.execute_sql(
                    "SELECT user_id, device_id FROM accounts"
                ).fetchall()
                if any(
                    tuple(identity) != (user_id, device_id) for identity in identities
                ):
                    raise LocalProtocolError(
                        "durable store account/device identity mismatch"
                    )
            adopted = "NioDurableMeta" in tables
            schema_current = adopted and _schema_is_current(
                self.database, tables, _MatrixStore.models, _MatrixStore.store_version
            )
            # The lifetime lease already excludes other supported writers.
            with nullcontext() if schema_current else self.database.atomic("IMMEDIATE"):
                if adopted:
                    row = self.database.execute_sql(
                        "SELECT version, stream_id, consumer_id, user_id, device_id "
                        "FROM NioDurableMeta WHERE id = 1"
                    ).fetchone()
                    if row is None or row[0] != 1:
                        raise LocalProtocolError("unsupported durable store version")
                    if row[2] != str(consumer_id):
                        raise LocalProtocolError("durable consumer identity mismatch")
                    if tuple(row[3:]) != (user_id, device_id):
                        raise LocalProtocolError(
                            "durable store account/device identity mismatch"
                        )
                    self.stream_id = UUID(row[1])
                else:
                    self._check_legacy_recovery(tables)
                self.matrix = _MatrixStore(
                    self.database,
                    user_id,
                    device_id,
                    self.path,
                    pickle_key,
                    schema_current=schema_current,
                )
                # Authenticate an existing pickle before writing the adoption marker.
                self.matrix.load_account()
                if not adopted:
                    self.stream_id = uuid4()
                    self._create_schema(consumer_id, user_id, device_id)
                    if source_store_class is DefaultStore:
                        self._adopt_trust(store_path, user_id, device_id)
            if (self.database.pragma("journal_mode") or "").lower() != "wal":
                self.database.execute_sql("PRAGMA journal_mode=WAL")
            self.database.execute_sql("PRAGMA synchronous=FULL")
            if offloop_checkpoint:
                self.database.execute_sql(
                    f"PRAGMA wal_autocheckpoint={WAL_AUTOCHECKPOINT_FALLBACK_PAGES}"
                )
                self.database.execute_sql(
                    f"PRAGMA journal_size_limit={WAL_CHECKPOINT_THRESHOLD_BYTES}"
                )
            self.database._after_commit = self._after_standalone_commit
            self._wal.open()
        except BaseException:
            self.close()
            raise

    def _check_legacy_recovery(self, tables: set[str]) -> None:
        """Refuse outstanding released-store work before any adoption writes."""
        tables = {table.lower() for table in tables}
        for table, predicate in (
            (
                "pendingtimelineevents",
                "generation > 0 AND admission_accepted = 0",
            ),
            ("syncrecoverygaps", "target_token != ''"),
            ("syncrecoveryabandonedrooms", "1"),
        ):
            if (
                table in tables
                and self.database.execute_sql(
                    f"SELECT 1 FROM {table} WHERE {predicate} LIMIT 1"
                ).fetchone()
            ):
                raise LocalProtocolError(
                    "durable adoption requires recovery to be drained or explicitly "
                    "settled using the prior release; outstanding legacy recovery "
                    "work or unacknowledged loss remains"
                )

    def _create_schema(self, consumer_id: UUID, user_id: str, device_id: str) -> None:
        statements = (
            "CREATE TABLE NioDurableMeta (id INTEGER PRIMARY KEY CHECK(id=1), "
            "version INTEGER NOT NULL, stream_id TEXT NOT NULL, consumer_id TEXT NOT NULL, "
            "user_id TEXT NOT NULL, device_id TEXT NOT NULL, cursor TEXT, acked_sequence INTEGER NOT NULL DEFAULT 0)",
            "CREATE TABLE NioDurableInput (id INTEGER PRIMARY KEY CHECK(id=1), "
            "body BLOB NOT NULL, continuation TEXT NOT NULL DEFAULT '{}')",
            "CREATE TABLE NioDurableBatch (sequence INTEGER PRIMARY KEY AUTOINCREMENT, "
            "records TEXT NOT NULL, completes_sync INTEGER NOT NULL CHECK(completes_sync IN (0,1)))",
            "CREATE TABLE NioDurableRoom (room_id TEXT PRIMARY KEY, metadata TEXT NOT NULL)",
            "CREATE TABLE NioDurableMember (room_id TEXT NOT NULL REFERENCES NioDurableRoom(room_id) "
            "ON DELETE CASCADE, user_id TEXT NOT NULL, member TEXT NOT NULL, PRIMARY KEY(room_id,user_id))",
            "CREATE TABLE NioDurableCrypto (kind TEXT NOT NULL, key TEXT NOT NULL, "
            "body TEXT NOT NULL, PRIMARY KEY(kind,key))",
        )
        for statement in statements:
            self.database.execute_sql(statement)
        self.database.execute_sql(
            "INSERT INTO NioDurableMeta (id,version,stream_id,consumer_id,user_id,device_id,cursor) "
            "VALUES (1,1,?,?,?,?,?)",
            (
                str(self.stream_id),
                str(consumer_id),
                user_id,
                device_id,
                self.matrix.load_sync_token(),
            ),
        )

    def _adopt_trust(self, sidecar_dir: Path, user_id: str, device_id: str) -> None:
        # Legacy trust sidecars stay at their original location, even if the DB
        # is a symlink into a different directory.
        sidecars = [
            (
                state,
                KeyStore(str(sidecar_dir / f"{user_id}_{device_id}.{suffix}_devices")),
            )
            for state, suffix in (
                (TrustState.verified, "trusted"),
                (TrustState.blacklisted, "blacklisted"),
                (TrustState.ignored, "ignored"),
            )
        ]
        with self.database.bind_ctx(self.matrix.models):
            for device in self.matrix.load_device_keys():
                key = Key.from_olmdevice(device)
                state = next(
                    (state for state, keys in sidecars if key in keys), TrustState.unset
                )
                row = self.matrix._get_device(device)
                DeviceTrustState.replace(device=row, state=state).execute()

    def _assert_open(self) -> None:
        if self._closed or self._pid != os.getpid():
            raise LocalProtocolError(
                "durable store is closed or belongs to another process"
            )

    def _require_transaction(self) -> None:
        self._assert_open()
        # Only a failed transaction() resets the mirrored loop state, so no other
        # transaction on this connection may carry durable mutations.
        if not self._transaction_depth:
            raise LocalProtocolError("durable mutation requires a transaction")

    def _after_standalone_commit(self, wrote: bool) -> None:
        # Durable transactions schedule separately, outside commit timing.
        if self._transaction_depth == 0:
            self._schedule_checkpoint(wrote)

    def _schedule_checkpoint(self, wrote: bool) -> None:
        try:
            self._checkpointer.schedule(wrote)
        except Exception:
            # The write already committed; maintenance must not invalidate it.
            logger.warning("Could not schedule durable WAL checkpoint")

    @contextmanager
    def transaction(
        self, *, phase: str = "transaction", sync_later: bool = False
    ) -> Iterator[None]:
        """Run one transaction, or a savepoint inside an open one.

        With ``sync_later``, an outermost commit skips its fsync, so it
        survives a process crash but not yet power loss; ``make_durable()``
        then syncs it off the event loop. Use it only for commits whose every
        effect outside the process waits for ``make_durable()``.
        """
        self._assert_open()
        outermost = self._transaction_depth == 0
        if outermost and self.database.in_transaction():
            raise LocalProtocolError(
                "durable transaction cannot join another transaction"
            )
        self._transaction_depth += 1
        self._invalidate_local_intent()
        wrote = False
        start = commit_start = end = 0.0
        changes_before = 0
        # Only a WAL already held open reports each failed writeback to an fsync.
        later = sync_later and outermost and self._wal.ready
        try:
            if outermost:
                start = time.monotonic()
                changes_before = self.database.connection().total_changes
            if later:
                self.database.execute_sql("PRAGMA synchronous=NORMAL")
            with self.database.atomic("IMMEDIATE"):
                if outermost and self._deferred_ack is not None:
                    self._save_ack(self._deferred_ack)
                yield
                if outermost:
                    commit_start = time.monotonic()
            if outermost:
                end = time.monotonic()
                self._deferred_ack = None
                wrote = self.database.connection().total_changes != changes_before
                if later:
                    self._wal.commits += 1
                else:
                    # This commit may have created the WAL: hold it open before
                    # any later commit skips its fsync.
                    self._wal.open()
        except BaseException:
            # A failed commit or nested rollback invalidates speculative writes.
            # Reload from this connection before comparing another projection.
            self._room_metadata = None
            self._loop_state = None
            raise
        finally:
            self._transaction_depth -= 1
            self._invalidate_local_intent()
            if later and not self._closed:
                self.database.execute_sql("PRAGMA synchronous=FULL")

        if outermost:
            if end - start >= _SLOW_COMMIT_SECONDS:
                logger.warning(
                    "Slow durable transaction: phase=%s total_ms=%.1f commit_ms=%.1f wrote=%s",
                    phase,
                    (end - start) * 1000,
                    (end - commit_start) * 1000,
                    wrote,
                )
            self._schedule_checkpoint(wrote)

    async def make_durable(self) -> None:
        """Wait, off the event loop, until every ``sync_later`` commit is synced.

        Call it before any effect outside the process that depends on such a
        commit. It returns only once nothing is left to sync, so code that
        reads the store right after it, without awaiting, sees durable state.
        A failed fsync raises its OSError here, closes the store and calls
        ``on_failure``.
        """
        while True:
            self._assert_open()
            if self._wal.synced >= self._wal.commits:
                return
            # A cancelled caller stops waiting, never the fsync or its outcome.
            try:
                await asyncio.shield(self._wal.flush())
            except OSError as error:
                if error is self._wal.error:
                    self._wal.error_reported = True
                raise

    def _fsync_failed(self) -> None:
        # The syncer already closed its descriptor. Don't write a deferred ack
        # or consume the error from an already-closed store in this callback.
        if not self._closed:
            self._deferred_ack = None
            self.close()

    def load_room_metadata(self) -> dict[str, str]:
        self._assert_open()
        if self._room_metadata is None:
            self._room_metadata = dict(
                self.database.execute_sql("SELECT room_id,metadata FROM NioDurableRoom")
            )
        return self._room_metadata.copy()

    def save_room_metadata(self, room_id: str, metadata: str) -> None:
        self._require_transaction()
        if self._room_metadata is None:
            self.load_room_metadata()
        assert self._room_metadata is not None
        if self._room_metadata.get(room_id) == metadata:
            return
        self.database.execute_sql(
            "INSERT INTO NioDurableRoom(room_id,metadata) VALUES(?,?) "
            "ON CONFLICT(room_id) DO UPDATE SET metadata=excluded.metadata",
            (room_id, metadata),
        )
        self._room_metadata[room_id] = metadata

    def _invalidate_local_intent(self) -> None:
        self._intent_cached = False
        self._local_intent = None

    def read_local_intent(self) -> dict[str, Any] | None:
        self._assert_open()
        if not self._intent_cached:
            row = self.database.execute_sql(
                "SELECT body FROM NioDurableCrypto WHERE kind='membership' AND key='current'"
            ).fetchone()
            self._local_intent = json.loads(row[0]) if row else None
            # Writes need a transaction, and every transaction boundary invalidates this.
            self._intent_cached = True
        # Callers edit their intent before explicitly saving it.
        return deepcopy(self._local_intent)

    def save_local_intent(
        self, intent: dict[str, Any], *, create: bool = False
    ) -> None:
        self._require_transaction()
        self.database.execute_sql(
            (
                "INSERT INTO NioDurableCrypto(kind,key,body) VALUES('membership','current',?)"
                if create
                else "UPDATE NioDurableCrypto SET body=? WHERE kind='membership' AND key='current'"
            ),
            (encode_json(intent),),
        )
        self._invalidate_local_intent()

    def delete_local_intent(self) -> None:
        self._require_transaction()
        self.database.execute_sql(
            "DELETE FROM NioDurableCrypto WHERE kind='membership'"
        )
        self._invalidate_local_intent()

    def _state(self) -> _LoopState:
        self._assert_open()
        if self._loop_state is None:
            cursor, acked_sequence = self.database.execute_sql(
                "SELECT cursor,acked_sequence FROM NioDurableMeta WHERE id=1"
            ).fetchone()
            row = self.database.execute_sql(
                "SELECT continuation FROM NioDurableInput WHERE id=1"
            ).fetchone()
            # A failed transaction leaves a deferred acknowledgement unwritten.
            deferred = self._deferred_ack
            pending = deque(
                sequence
                for (sequence,) in self.database.execute_sql(
                    "SELECT sequence FROM NioDurableBatch ORDER BY sequence"
                )
                if sequence != deferred
            )
            self._loop_state = _LoopState(
                cursor, deferred or acked_sequence, row[0] if row else None, pending
            )
        return self._loop_state

    @property
    def cursor(self) -> str | None:
        return self._state().cursor

    def set_cursor(self, cursor: str) -> None:
        self._require_transaction()
        state = self._state()
        self.database.execute_sql(
            "UPDATE NioDurableMeta SET cursor=? WHERE id=1", (cursor,)
        )
        state.cursor = cursor

    @property
    def acked_sequence(self) -> int:
        return self._state().acked_sequence

    @property
    def progress_generation(self) -> int:
        """Monotonic progress from committed publication and acknowledgement."""
        state = self._state()
        newest = state.pending[-1] if state.pending else 0
        return state.acked_sequence + max(state.acked_sequence, newest)

    @property
    def input(self) -> tuple[bytes, dict[str, Any]] | None:
        if not self.has_input():
            return None
        row = self.database.execute_sql(
            "SELECT body,continuation FROM NioDurableInput WHERE id=1"
        ).fetchone()
        return bytes(row[0]), self._decode_continuation(row[1])

    def has_input(self) -> bool:
        return self._state().continuation is not None

    @property
    def continuation(self) -> dict[str, Any] | None:
        # Decode a fresh value each time; callers edit it before saving it.
        encoded = self._state().continuation
        return self._decode_continuation(encoded) if encoded is not None else None

    @staticmethod
    def _decode_continuation(encoded: str) -> dict[str, Any]:
        continuation = json.loads(encoded)
        if not isinstance(continuation, dict):
            raise LocalProtocolError("invalid stored continuation")
        return continuation

    def capture(self, body: bytes) -> None:
        self._require_transaction()
        state = self._state()
        if state.continuation is not None:
            raise LocalProtocolError("cannot replace unfinished durable response")
        self.database.execute_sql(
            "INSERT INTO NioDurableInput(id,body) VALUES(1,?)", (body,)
        )
        state.continuation = "{}"

    def save_continuation(self, continuation: dict[str, Any]) -> None:
        self._require_transaction()
        state = self._state()
        encoded = encode_json(continuation)
        self.database.execute_sql(
            "UPDATE NioDurableInput SET continuation=? WHERE id=1", (encoded,)
        )
        if state.continuation is not None:
            state.continuation = encoded

    def finish_input(self) -> None:
        self._require_transaction()
        state = self._state()
        self.database.execute_sql("DELETE FROM NioDurableInput WHERE id=1")
        state.continuation = None

    def publish(
        self,
        records: tuple[SyncRecord, ...],
        *,
        completes_sync: bool = False,
        encoded_records: str | None = None,
    ) -> SyncBatch:
        self._require_transaction()
        state = self._state()
        cursor = self.database.execute_sql(
            "INSERT INTO NioDurableBatch(records,completes_sync) VALUES(?,?)",
            (
                (
                    encoded_records
                    if encoded_records is not None
                    else encode_records(records)
                ),
                completes_sync,
            ),
        )
        state.pending.append(cursor.lastrowid)
        return SyncBatch(self.stream_id, cursor.lastrowid, records, completes_sync)

    def has_batches(self) -> bool:
        return bool(self._state().pending)

    def is_only_pending(self, batch: SyncBatch) -> bool:
        self._assert_open()
        if self._transaction_depth or batch.stream_id != self.stream_id:
            return False
        state = self._state()
        return (
            batch.sequence > state.acked_sequence
            and len(state.pending) == 1
            and state.pending[0] == batch.sequence
        )

    @property
    def pending_bytes(self) -> int:
        """Count queued payload bytes without loading them on SQLite 3.43+."""
        self._assert_open()
        byte_length = (
            "octet_length(records)"
            if self.database.server_version >= (3, 43, 0)
            else "length(CAST(records AS BLOB))"
        )
        # An acknowledged batch can await its deletion; see ack().
        return self.database.execute_sql(
            f"SELECT COALESCE(SUM({byte_length}),0) FROM NioDurableBatch "
            "WHERE sequence>?",
            (self._state().acked_sequence,),
        ).fetchone()[0]

    def next_batch(self) -> SyncBatch | None:
        if not self.has_batches():
            return None
        row = self.database.execute_sql(
            "SELECT sequence,records,completes_sync FROM NioDurableBatch ORDER BY sequence LIMIT 1"
        ).fetchone()
        if row is None:
            return None
        try:
            return SyncBatch(
                self.stream_id, row[0], decode_records(row[1]), bool(row[2])
            )
        except (ValueError, TypeError, KeyError) as error:
            raise LocalProtocolError("invalid stored durable batch") from error

    def ack(self, batch: SyncBatch) -> None:
        self._assert_open()
        if batch.stream_id != self.stream_id:
            raise LocalProtocolError("batch belongs to another durable stream")
        state = self._state()
        if batch.sequence <= state.acked_sequence:
            return
        if not state.pending or batch.sequence != state.pending[0]:
            raise LocalProtocolError("acknowledgement must name the oldest batch")
        if (
            not batch.records
            and len(state.pending) == 1
            and not self._transaction_depth
        ):
            # A crash before the consumer acknowledges already redelivers the
            # batch, and an empty one repeats no record. So the acknowledgement
            # of the only queued, empty batch costs no commit of its own: the
            # next transaction, or close(), writes it.
            state.pending.popleft()
            state.acked_sequence = self._deferred_ack = batch.sequence
            return
        with self.transaction(phase="ack"):
            self._save_ack(batch.sequence)
            state.pending.popleft()
            state.acked_sequence = batch.sequence

    def _save_ack(self, sequence: int) -> None:
        self.database.execute_sql(
            "DELETE FROM NioDurableBatch WHERE sequence=?", (sequence,)
        )
        self.database.execute_sql(
            "UPDATE NioDurableMeta SET acked_sequence=? WHERE id=1", (sequence,)
        )

    def _assert_closable(self) -> None:
        if not self._closed and self.database.in_transaction():
            # As Peewee refuses, but before anything is released: the lease
            # has to outlive the connection, and close() can be called again.
            raise OperationalError(
                "Attempting to close database while transaction is open."
            )

    def close(self) -> None:
        """Release the database and its lease.

        Sync the ``sync_later`` commits ``make_durable()`` has not. If that
        fsync fails, or one still in flight, call ``on_failure`` and raise its
        OSError once everything is released. If the worker already closed the
        store but no waiter received its OSError, report it on explicit close.
        """
        if self._closed:
            if self._wal.error is not None and not self._wal.error_reported:
                self._wal.error_reported = True
                raise self._wal.error
            return
        self._assert_closable()
        try:
            # Stop maintenance before flushing a deferred ack or releasing the lease.
            self._checkpointer.close()
            self.database._after_commit = None
            if self._deferred_ack is not None:
                # Best effort: losing this write only redelivers an empty batch.
                with suppress(Exception), self.transaction(phase="close"):
                    pass
        finally:
            try:
                # The fsync worker ends before the lease that covers its WAL.
                self._wal.close()
            finally:
                try:
                    if not self.database.is_closed():
                        self.database.close()
                finally:
                    self.database.revoked = True
                    self._closed = True
                    self._loop_state = None
                    self._lease.close()
                    # Whichever fsync failed, the worker's or the one above.
                    if self._wal.error is not None and self.on_failure is not None:
                        self.on_failure()
