"""One SQLite transaction boundary for input, crypto and output batches."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from collections import deque
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext, suppress
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from peewee import SqliteDatabase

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
from .model import SyncBatch, SyncRecord, decode_records, encode_json, encode_records

logger = logging.getLogger(__name__)

_SLOW_COMMIT_SECONDS = 0.1
_WAL_CHECKPOINT_THRESHOLD_BYTES = 4 * 1024 * 1024
_WAL_AUTOCHECKPOINT_FALLBACK_PAGES = 16000
_WAL_PARTIAL_RETRY_COMMITS = 64
_WAL_WARN_UNCHECKPOINTED_FRAMES = 4000
_SLOW_CHECKPOINT_SECONDS = 0.1


def _sqlite_supports_offloop_checkpoint(version: tuple[int, ...]) -> bool:
    """Whether SQLite includes the WAL-reset race fix."""
    return (
        version >= (3, 51, 3)
        or (3, 50, 7) <= version < (3, 51, 0)
        or (3, 44, 6) <= version < (3, 45, 0)
    )


class _Database(SqliteDatabase):
    revoked = False
    server_version = sqlite3.sqlite_version_info

    if TYPE_CHECKING:
        _timeout: float

        def _add_conn_hooks(self, connection: sqlite3.Connection) -> None: ...

    def _connect(self) -> sqlite3.Connection:
        # Peewee can select a different SQLite library. Both durable connections
        # must share the same library's in-process WAL locking.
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
        self._offloop_checkpoint_enabled = _sqlite_supports_offloop_checkpoint(
            sqlite3.sqlite_version_info
        )
        self._checkpoint_lock = threading.Lock()
        self._checkpoint_closing = False
        self._checkpoint_thread: threading.Thread | None = None
        self._checkpoint_conn: sqlite3.Connection | None = None
        self._writes_since_checkpoint = 0
        self._last_checkpoint_incomplete = False
        self._room_metadata: dict[str, str] | None = None
        self._transaction_depth = 0
        self._intent_cached = False
        self._local_intent: dict[str, Any] | None = None
        self._loop_state: _LoopState | None = None
        # An acknowledged empty batch whose deletion the next commit writes.
        self._deferred_ack: int | None = None
        self._lease = FileLease(self.path)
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
                        self._adopt_trust(database_path.parent, user_id, device_id)
            if (self.database.pragma("journal_mode") or "").lower() != "wal":
                self.database.execute_sql("PRAGMA journal_mode=WAL")
            self.database.execute_sql("PRAGMA synchronous=FULL")
            if self._offloop_checkpoint_enabled:
                self.database.execute_sql(
                    f"PRAGMA wal_autocheckpoint={_WAL_AUTOCHECKPOINT_FALLBACK_PAGES}"
                )
                self.database.execute_sql(
                    f"PRAGMA journal_size_limit={_WAL_CHECKPOINT_THRESHOLD_BYTES}"
                )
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

    @contextmanager
    def transaction(self, *, phase: str = "transaction") -> Iterator[None]:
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
        try:
            if outermost:
                start = time.monotonic()
                changes_before = self.database.connection().total_changes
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
        except BaseException:
            # A failed commit or nested rollback invalidates speculative writes.
            # Reload from this connection before comparing another projection.
            self._room_metadata = None
            self._loop_state = None
            raise
        finally:
            self._transaction_depth -= 1
            self._invalidate_local_intent()

        if outermost:
            if end - start >= _SLOW_COMMIT_SECONDS:
                logger.warning(
                    "Slow durable transaction: phase=%s total_ms=%.1f commit_ms=%.1f wrote=%s",
                    phase,
                    (end - start) * 1000,
                    (end - commit_start) * 1000,
                    wrote,
                )
            try:
                self._maybe_checkpoint(wrote)
            except Exception:
                # The write already committed; maintenance must not invalidate it.
                logger.warning("Could not schedule durable WAL checkpoint")

    def _maybe_checkpoint(self, wrote: bool) -> None:
        if (
            not self._offloop_checkpoint_enabled
            or not wrote
            or self._closed
            or self._pid != os.getpid()
        ):
            return
        if self._checkpoint_thread is not None:
            if self._checkpoint_thread.is_alive():
                return
            self._checkpoint_thread.join()
            self._checkpoint_thread = None
        self._writes_since_checkpoint += 1
        if (
            self._last_checkpoint_incomplete
            and self._writes_since_checkpoint < _WAL_PARTIAL_RETRY_COMMITS
        ):
            return
        try:
            size = Path(f"{self.path}-wal").stat().st_size
        except FileNotFoundError:
            return
        if size <= _WAL_CHECKPOINT_THRESHOLD_BYTES:
            return
        self._writes_since_checkpoint = 0
        self._checkpoint_thread = threading.Thread(
            target=self._run_wal_checkpoint, name="nio-wal-checkpoint", daemon=True
        )
        try:
            self._checkpoint_thread.start()
        except Exception:
            self._checkpoint_thread = None
            raise

    def _run_wal_checkpoint(self) -> None:
        conn = None
        try:
            conn = sqlite3.connect(
                str(self.path),
                timeout=0.1,
                isolation_level=None,
                check_same_thread=False,
            )
            with self._checkpoint_lock:
                if self._checkpoint_closing:
                    return
                self._checkpoint_conn = conn
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("PRAGMA wal_autocheckpoint=0")
            start = time.monotonic()
            row = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
            if row is None:
                self._last_checkpoint_incomplete = True
                return
            busy, log_frames, checkpointed_frames = row
            elapsed = time.monotonic() - start
            self._last_checkpoint_incomplete = (
                bool(busy) or log_frames < 0 or checkpointed_frames < log_frames
            )
            if (
                elapsed >= _SLOW_CHECKPOINT_SECONDS
                or busy
                or log_frames - checkpointed_frames >= _WAL_WARN_UNCHECKPOINTED_FRAMES
            ):
                logger.warning(
                    "Durable WAL checkpoint: busy=%s log_frames=%s checkpointed_frames=%s elapsed_ms=%.1f",
                    busy,
                    log_frames,
                    checkpointed_frames,
                    elapsed * 1000,
                )
        except sqlite3.Error:
            self._last_checkpoint_incomplete = True
            logger.warning("Durable WAL checkpoint failed")
        finally:
            if conn is not None:
                with self._checkpoint_lock:
                    self._checkpoint_conn = None
                    conn.close()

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

    def close(self) -> None:
        if self._closed:
            return
        if self._deferred_ack is not None and not self._transaction_depth:
            # Best effort: losing this write only redelivers an empty batch.
            with suppress(Exception), self.transaction(phase="close"):
                pass
        if self._pid == os.getpid():
            with self._checkpoint_lock:
                self._checkpoint_closing = True
                if self._checkpoint_conn is not None:
                    self._checkpoint_conn.interrupt()
            if self._checkpoint_thread is not None:
                # Never release the lifetime lease while the worker owns a handle.
                self._checkpoint_thread.join()
        self._checkpoint_thread = None
        self._checkpoint_conn = None
        if not self.database.is_closed():
            self.database.close()
        self.database.revoked = True
        self._closed = True
        self._loop_state = None
        self._lease.close()
