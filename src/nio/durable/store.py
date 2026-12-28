"""One SQLite transaction boundary for input, crypto and output batches."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sqlite3
import time
from collections import deque
from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import asynccontextmanager, contextmanager, nullcontext, suppress
from copy import deepcopy
from dataclasses import dataclass
from enum import Enum, auto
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
from ..store._filename import checked_store_filename
from ..store._sqlite_lease import FileLease
from ..store.database import _schema_is_current
from ._wal import (
    WAL_AUTOCHECKPOINT_FALLBACK_PAGES,
    WAL_CHECKPOINT_THRESHOLD_BYTES,
    WalCheckpointer,
    _drain_close,
    _SqliteWriter,
    _start_close,
    _WriteJob,
    sqlite_supports_offloop_checkpoint,
)
from .model import SyncBatch, SyncRecord, decode_records, encode_json, encode_records

logger = logging.getLogger(__name__)

_SLOW_COMMIT_SECONDS = 0.1


class _LocalIntentState(Enum):
    UNLOADED = auto()


class _Database(SqliteDatabase):
    revoked = False
    server_version = sqlite3.sqlite_version_info
    _last_commit_changes = 0

    def __init__(self, store: DurableStore, **kwargs: Any) -> None:
        self._store = store
        super().__init__(
            str(store.path), thread_safe=False, check_same_thread=False, **kwargs
        )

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
            with suppress(Exception):
                self._close(conn)
            raise
        return conn

    def connect(self, reuse_if_open=False):
        self._store._assert_open()
        return super().connect(reuse_if_open)

    def cursor(self, *args, **kwargs):
        self._store._wait_commit_sync()
        return super().cursor(*args, **kwargs)

    def connection(self) -> sqlite3.Connection:
        self._store._wait_commit_sync()
        return super().connection()

    def transaction_depth(self) -> int:
        # Peewee atomic() chooses BEGIN or SAVEPOINT before executing SQL.
        if self._store._committing is not None:
            self._store._wait_commit_sync()
        return super().transaction_depth()

    def commit(self) -> None:
        conn = self.connection()
        try:
            self._store._committing = job = self._store._writer.submit(conn, "COMMIT")
        except Exception as exc:
            error: BaseException = exc
        else:
            # If interrupted, leave the job for the next barrier to settle.
            job.done.wait()
            self._store._committing = None
            if job.error is None:
                self._store._record_commit_changes(job.changes)
                return
            error = job.error
        self._store._record_commit_error(error, reported=True)
        if not self.in_transaction():
            self._store._close_failed_commit()
        raise error

    def pop_transaction(self):
        tx = super().pop_transaction()
        if self._store._commit_error is not None and not self.in_transaction():
            self._store._close_failed_commit()
        return tx

    def _record_changes(self, changes: int) -> bool:
        wrote = changes != self._last_commit_changes
        self._last_commit_changes = changes
        return wrote

    def rollback(self) -> Any:
        if self._store._commit_error is not None or self._store._committing is not None:
            # Peewee may try to roll back after a failed or interrupted commit.
            # In either case the writer owns the commit and its rollback.
            return
        conn = self.connection()
        try:
            return super().rollback()
        finally:
            # SQLite counts changes even when the transaction rolls back.
            self._record_changes(conn.total_changes)

    def _close(self, conn: sqlite3.Connection) -> None:
        self._store._writer.submit(conn, None).wait()

    def _assert_no_transaction(self) -> None:
        if self.in_transaction():
            raise OperationalError(
                "Attempting to close database while transaction is open."
            )

    def close(self) -> bool:
        self._assert_no_transaction()
        if self.is_closed():
            return False
        # Keep Peewee's connection state if native close failed, so teardown
        # can retry and the lease still covers the live connection.
        self._close(self._state.conn)  # type: ignore[attr-defined]
        self._state.reset()  # type: ignore[attr-defined]
        return True

    async def _aclose(self) -> None:
        self._assert_no_transaction()
        if not self.is_closed():
            job = self._store._writer.submit(
                self._state.conn, None, _WriteJob.resolve  # type: ignore[attr-defined]
            )
            assert job.future is not None
            try:
                await _drain_close(job.future)
            finally:
                if job.done.is_set() and job.error is None:
                    self._state.reset()  # type: ignore[attr-defined]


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
    """Single-connection persistence used by one durable sync session.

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
        database_path = store_path / (
            database_name
            or checked_store_filename(store_path, user_id, device_id, "db")
        )
        self.path = database_path.resolve()
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None
        self._committing: _WriteJob | None = None
        self._commit_error: BaseException | None = None
        self._commit_error_reported = False
        self._commit_timing = ("", 0.0, 0.0)
        self._body_task: asyncio.Task | None = None
        self._pid = os.getpid()
        offloop_checkpoint = sqlite_supports_offloop_checkpoint(
            sqlite3.sqlite_version_info
        )
        self._checkpointer = WalCheckpointer(self.path, enabled=offloop_checkpoint)
        self._room_metadata: dict[str, str] | None = None
        self._transaction_depth = 0
        self._local_intent: dict[str, Any] | None | _LocalIntentState = (
            _LocalIntentState.UNLOADED
        )
        self._loop_state: _LoopState | None = None
        # An acknowledged empty batch whose deletion the next commit writes.
        self._deferred_ack: int | None = None
        self.on_failure: Callable[[], None] | None = None
        self.on_commit: Callable[[], None] | None = None
        self.on_rollback: Callable[[], None] | None = None
        self._warm_crypto_cache: Callable[[], object] | None = None
        self._lease = FileLease(self.path)
        self._writer = _SqliteWriter()
        self.database = _Database(
            self,
            pragmas={
                "foreign_keys": 1,
                "secure_delete": "fast",
                "synchronous": "FULL",
                "cache_spill": "OFF",
            },
            timeout=5,
        )
        # Once SQLite is open, teardown needs the writer to close it.
        try:
            self._writer.start()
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
                self._writer.submit(
                    self.database.connection(), "PRAGMA journal_mode=WAL"
                ).wait()
            if offloop_checkpoint:
                self.database.execute_sql(
                    f"PRAGMA wal_autocheckpoint={WAL_AUTOCHECKPOINT_FALLBACK_PAGES}"
                )
                self.database.execute_sql(
                    f"PRAGMA journal_size_limit={WAL_CHECKPOINT_THRESHOLD_BYTES}"
                )
            self._warm_caches()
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
        sidecars = []
        for state, suffix in (
            (TrustState.verified, "trusted_devices"),
            (TrustState.blacklisted, "blacklisted_devices"),
            (TrustState.ignored, "ignored_devices"),
        ):
            filename = checked_store_filename(sidecar_dir, user_id, device_id, suffix)
            sidecars.append((state, KeyStore(str(sidecar_dir / filename))))
        with self.database.bind_ctx(self.matrix.models):
            for device in self.matrix.load_device_keys():
                key = Key.from_olmdevice(device)
                state = next(
                    (state for state, keys in sidecars if key in keys), TrustState.unset
                )
                row = self.matrix._get_device(device)
                DeviceTrustState.replace(device=row, state=state).execute()

    def _assert_open(self) -> None:
        if (
            self._closed
            or self.database.revoked
            or self._commit_error is not None
            or self._pid != os.getpid()
        ):
            raise LocalProtocolError(
                "durable store is closed or belongs to another process"
            )
        if (
            self._close_task is not None
            and self._close_task is not self._current_task()
        ):
            raise LocalProtocolError("durable store is closing")

    @staticmethod
    def _current_task() -> asyncio.Task | None:
        try:
            return asyncio.current_task()
        except RuntimeError:
            return None

    def _require_transaction(self) -> None:
        self._assert_open()
        if not self._transaction_depth:
            raise LocalProtocolError("durable mutation requires a transaction")

    def _record_commit_changes(self, changes: int) -> bool:
        wrote = self.database._record_changes(changes)
        try:
            self._checkpointer.schedule(wrote)
        except Exception:
            # The write already committed; maintenance must not invalidate it.
            logger.warning("Could not schedule durable WAL checkpoint")
        return wrote

    def _warm_caches(self) -> None:
        # No polling accessor should have to wait synchronously for the writer,
        # including the first poll following an unrelated rolled-back body.
        if self._loop_state is None:
            self._state()
        if self._room_metadata is None:
            self.load_room_metadata()
        if self._local_intent is _LocalIntentState.UNLOADED:
            self.read_local_intent()
        if self._warm_crypto_cache is not None:
            self._warm_crypto_cache()

    def _invalidate_caches(self) -> None:
        self._room_metadata = None
        self._loop_state = None
        self._local_intent = _LocalIntentState.UNLOADED
        if self.on_rollback is not None:
            self.on_rollback()

    def _rollback_outer(self) -> None:
        try:
            self.database.rollback()
        finally:
            self.database.pop_transaction()

    @contextmanager
    def _transaction_body(
        self, on_body_error: Callable[[], None] | None
    ) -> Generator[None, None, None]:
        """Leave a successful outer transaction on Peewee's stack until commit."""
        self._assert_open()
        nested = self._transaction_depth > 0
        task = self._current_task()
        if nested:
            if task is not self._body_task:
                raise LocalProtocolError("another durable transaction body is active")
        else:
            if self.database.in_transaction():
                raise LocalProtocolError(
                    "durable transaction cannot join another transaction"
                )
            self.database.transaction("IMMEDIATE").__enter__()
            self._body_task = task
        self._transaction_depth += 1
        try:
            if nested:
                with self.database.savepoint():
                    yield
            else:
                if self._deferred_ack is not None:
                    self._save_ack(self._deferred_ack)
                yield
                self._warm_caches()
        except BaseException:
            try:
                if not nested:
                    self._rollback_outer()
            finally:
                self._invalidate_caches()
                self._transaction_depth -= 1
                if on_body_error is not None:
                    on_body_error()
            raise
        else:
            self._transaction_depth -= 1
        finally:
            if not nested:
                self._body_task = None

    def _submit_commit(
        self,
        phase: str,
        start: float,
        on_body_error: Callable[[], None] | None,
        *,
        asynchronous: bool,
    ) -> _WriteJob:
        self._commit_timing = (phase, start, time.monotonic())
        try:
            job = self._writer.submit(
                self.database.connection(),
                "COMMIT",
                self._settle_commit if asynchronous else None,
            )
        except BaseException:
            try:
                try:
                    self._rollback_outer()
                finally:
                    self._invalidate_caches()
                    if on_body_error is not None:
                        on_body_error()
            except BaseException:
                # A failed rollback or disposal must not hide the submission error.
                logger.warning(
                    "Could not discard durable transaction after submission failed",
                    exc_info=True,
                )
            raise
        job.durable_tx = True
        self._committing = job
        return job

    def _settle_commit(self, job: _WriteJob) -> None:
        if self._committing is not job:
            return  # A synchronous caller may already have settled it.
        self._committing = None
        if job.durable_tx:
            self.database.pop_transaction()
        if job.error is not None:
            self._record_commit_error(job.error, reported=False)
            self._close_failed_commit()
        elif not job.durable_tx:
            self._record_commit_changes(job.changes)
        else:
            self._deferred_ack = None
            # The worker has handed back ownership of the connection.
            wrote = self._record_commit_changes(job.changes)
            phase, start, commit_start = self._commit_timing
            end = time.monotonic()
            if end - start >= _SLOW_COMMIT_SECONDS:
                logger.warning(
                    "Slow durable transaction: phase=%s total_ms=%.1f commit_ms=%.1f wrote=%s",
                    phase,
                    (end - start) * 1000,
                    (end - commit_start) * 1000,
                    wrote,
                )
            if wrote and self.on_commit is not None:
                try:
                    self.on_commit()
                except Exception:
                    logger.warning(
                        "Could not notify durable commit observers", exc_info=True
                    )
        job.resolve()

    def _record_commit_error(self, error: BaseException, *, reported: bool) -> None:
        self._invalidate_caches()
        self._deferred_ack = None
        self._commit_error = error
        self._commit_error_reported = reported

    def _close_failed_commit(self) -> None:
        # Never write again. Close the native connection on the writer even
        # on this exceptional path, before notifying the owner or waiters.
        try:
            self._checkpointer.close()
            self._close_connection_sync()
        except Exception:
            logger.warning(
                "Could not close durable store after SQLite commit failure",
                exc_info=True,
            )
        if self.on_failure is not None:
            try:
                self.on_failure()
            except Exception:
                logger.warning(
                    "Could not notify durable commit failure observer", exc_info=True
                )

    def _settle_pending_commit_sync(self) -> _WriteJob | None:
        if (job := self._committing) is not None:
            job.done.wait()
            self._settle_commit(job)
        return job

    def _wait_commit_sync(self) -> None:
        self._assert_open()
        job = self._settle_pending_commit_sync()
        if job is not None and job.error is not None:
            self._commit_error_reported = True
            raise job.error
        if self._transaction_depth and self._body_task is not self._current_task():
            raise LocalProtocolError("another durable transaction body is active")

    @contextmanager
    def transaction(
        self,
        *,
        phase: str = "transaction",
        on_body_error: Callable[[], None] | None = None,
    ) -> Generator[None, None, None]:
        """Run a synchronous transaction (or nested savepoint), committing off-thread."""
        self._wait_commit_sync()
        start = time.monotonic()
        with self._transaction_body(on_body_error):
            yield
        if not self._transaction_depth:
            self._submit_commit(phase, start, on_body_error, asynchronous=False)
            self._wait_commit_sync()

    @asynccontextmanager
    async def async_transaction(
        self,
        *,
        phase: str = "transaction",
        on_body_error: Callable[[], None] | None = None,
    ) -> AsyncGenerator[None, None]:
        """Run a synchronous body on the loop and await its FULL commit off-loop.

        Don't await in the body, except to enter/exit a nested savepoint. Once
        submitted, commit and settlement continue even if the caller cancels.
        """
        await self.make_durable()
        start = time.monotonic()
        with self._transaction_body(on_body_error):
            yield
        if not self._transaction_depth:
            await self._await_commit(
                self._submit_commit(phase, start, on_body_error, asynchronous=True)
            )

    async def _await_commit(self, job: _WriteJob) -> None:
        try:
            completion = job.completion()
            if not completion.done():
                # Unlike shield(), wait() does not log a later error when the
                # waiter cancels. Settlement owns reporting abandoned commits.
                await asyncio.wait((completion,))
            completion.result()
            self._settle_commit(job)  # Needed when the submitting loop is stopped.
            if job.error is not None:
                raise job.error
        except BaseException as error:
            if error is self._commit_error:
                self._commit_error_reported = True
            raise

    async def make_durable(self) -> None:
        """Wait for pending FULL commits, or return immediately when idle.

        SQLite reports a failed disk sync as an OperationalError. A failed
        commit closes the store and calls on_failure, even if nobody awaits it.
        """
        while self._committing is not None:
            self._assert_open()
            await self._await_commit(self._committing)
        self._assert_open()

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

    def read_local_intent(self) -> dict[str, Any] | None:
        self._assert_open()
        if self._local_intent is _LocalIntentState.UNLOADED:
            row = self.database.execute_sql(
                "SELECT body FROM NioDurableCrypto WHERE kind='membership' AND key='current'"
            ).fetchone()
            self._local_intent = json.loads(row[0]) if row else None
        # Callers edit their intent before explicitly saving it.
        return deepcopy(self._local_intent)

    def save_local_intent(
        self, intent: dict[str, Any], *, create: bool = False
    ) -> None:
        self._require_transaction()
        cursor = self.database.execute_sql(
            (
                "INSERT INTO NioDurableCrypto(kind,key,body) VALUES('membership','current',?)"
                if create
                else "UPDATE NioDurableCrypto SET body=? WHERE kind='membership' AND key='current'"
            ),
            (encode_json(intent),),
        )
        self._local_intent = deepcopy(intent) if cursor.rowcount else None

    def delete_local_intent(self) -> None:
        self._require_transaction()
        self.database.execute_sql(
            "DELETE FROM NioDurableCrypto WHERE kind='membership'"
        )
        self._local_intent = None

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
        if batch.stream_id != self.stream_id:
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

    def _ack_state(self, batch: SyncBatch) -> _LoopState | None:
        if batch.stream_id != self.stream_id:
            raise LocalProtocolError("batch belongs to another durable stream")
        state = self._state()
        if batch.sequence <= state.acked_sequence:
            return None
        if not state.pending or batch.sequence != state.pending[0]:
            raise LocalProtocolError("acknowledgement must name the oldest batch")
        return state

    def _try_fast_ack(self, batch: SyncBatch) -> bool:
        if (state := self._ack_state(batch)) is None:
            return True
        if (
            not (batch.records or self._transaction_depth or self._committing)
            and len(state.pending) == 1
        ):
            # The only pending batch is empty. Deferring its deletion to the
            # next commit or close cannot redeliver any records after a crash.
            state.pending.popleft()
            state.acked_sequence = self._deferred_ack = batch.sequence
            return True
        return False

    def ack(self, batch: SyncBatch) -> None:
        self._wait_commit_sync()
        if not self._try_fast_ack(batch):
            with self.transaction(phase="ack"):
                self._ack_in_transaction(batch)

    def _ack_in_transaction(self, batch: SyncBatch) -> None:
        self._require_transaction()
        if (state := self._ack_state(batch)) is not None:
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
        if (
            not self._closed
            and self._pid == os.getpid()
            and (
                self._transaction_depth
                or (self._committing is None and self.database.in_transaction())
            )
        ):
            raise OperationalError(
                "Attempting to close database while transaction is open."
            )

    def _finish_close(self) -> None:
        self.database.revoked = True
        self._lease.close()
        self._closed = True
        self._invalidate_caches()

    def _close_connection_sync(self) -> None:
        if self._pid == os.getpid():
            self.database.close()
        self._writer.stop()
        self._finish_close()

    def _report_commit_error(self) -> None:
        if self._commit_error is not None and not self._commit_error_reported:
            self._commit_error_reported = True
            raise self._commit_error

    def close(self) -> None:
        """Synchronously stop workers and release the lease, reporting commit errors."""
        if not self._closed:
            self._assert_closable()
            if self._pid != os.getpid():
                self._checkpointer.close()
                self._close_connection_sync()
                return
            if self._close_task is not None:
                raise OperationalError(
                    "Asynchronous durable store close is in progress."
                )
            self._settle_pending_commit_sync()
            if not self._closed:
                self._checkpointer.close()
                try:
                    if self._deferred_ack is not None:
                        # Losing this write only redelivers an empty batch.
                        with self.transaction(phase="close"):
                            pass
                except Exception as error:
                    self._deferred_ack_flush_failed(error)
                finally:
                    if not self._closed:
                        self._close_connection_sync()
        self._report_commit_error()

    def _deferred_ack_flush_failed(self, error: Exception) -> None:
        if error is self._commit_error:
            # Only the internal flush saw the error. Explicit close reports it.
            self._commit_error_reported = False

    async def _aclose(self) -> None:
        cancelled: asyncio.CancelledError | None = None

        async def drain(work: asyncio.Future[Any]) -> None:
            nonlocal cancelled
            try:
                await _drain_close(work)
            except asyncio.CancelledError as error:
                cancelled = error

        async def settle_commit() -> None:
            if (job := self._committing) is not None:
                try:
                    await drain(job.completion())
                except Exception as error:
                    # Only the already-settled commit error can be deferred to
                    # the explicit caller. A broken wait must abort teardown.
                    if self._committing is not None or error is not job.error:
                        raise
                else:
                    self._settle_commit(job)

        await settle_commit()
        if not self._closed:
            loop = asyncio.get_running_loop()
            await drain(loop.run_in_executor(None, self._checkpointer.close))
            try:
                if self._deferred_ack is not None:
                    async with self.async_transaction(phase="close"):
                        pass
            except asyncio.CancelledError as error:
                cancelled = error
                await settle_commit()
            except Exception as error:
                self._deferred_ack_flush_failed(error)
            finally:
                if not self._closed:
                    try:
                        await self.database._aclose()
                    except asyncio.CancelledError as error:
                        cancelled = error
                    finally:
                        if self.database.is_closed():
                            await drain(loop.run_in_executor(None, self._writer.stop))
                            self._finish_close()
        if cancelled is not None:
            raise cancelled

    async def aclose(self) -> None:
        """Stop both workers off-loop and release the lease, even if cancelled.

        An active transaction body prevents close; a pending commit doesn't.
        The first explicit close reports any commit error no caller received.
        Caller cancellation is propagated after teardown finishes.
        """
        self._assert_closable()
        if self._pid != os.getpid():
            self.close()
            return
        if not self._closed:
            if self._close_task is None:
                self._close_task = _start_close(self._aclose())
            task = self._close_task
            try:
                await _drain_close(task)
            finally:
                if self._close_task is task and task.done():
                    self._close_task = None
        self._report_commit_error()
