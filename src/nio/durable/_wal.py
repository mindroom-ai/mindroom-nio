"""Off-loop WAL maintenance for a leased durable database."""

from __future__ import annotations

import asyncio
import logging
import os
import sqlite3
import threading
import time
from collections.abc import Callable, Coroutine
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from queue import SimpleQueue
from typing import Any, Literal

logger = logging.getLogger(__name__)

WAL_CHECKPOINT_THRESHOLD_BYTES = 4 * 1024 * 1024
WAL_AUTOCHECKPOINT_FALLBACK_PAGES = 16000
_WAL_RETRY_COMMITS = 64
_WAL_WARN_UNCHECKPOINTED_FRAMES = 4000
_SLOW_CHECKPOINT_SECONDS = 0.1


def sqlite_supports_offloop_checkpoint(version: tuple[int, ...]) -> bool:
    """Whether SQLite includes the WAL-reset race fix."""
    return (
        version >= (3, 51, 3)
        or (3, 50, 7) <= version < (3, 51, 0)
        or (3, 44, 6) <= version < (3, 45, 0)
    )


def _start_close(coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
    # Start eagerly (also on 3.12–3.13) so asyncio.run() shutdown cannot
    # cancel a close task before it has entered its cancellation-safe code.
    return asyncio.Task(coro, loop=asyncio.get_running_loop(), eager_start=True)


async def _drain_close(work: asyncio.Future[Any]) -> None:
    """Keep waiting through cancellation so loop shutdown cannot strand a lease."""
    if not work.done() and work.get_loop() is not asyncio.get_running_loop():
        raise RuntimeError("Close work belongs to another event loop")
    cancelled = None
    while not work.done():
        try:
            await asyncio.wait((work,))
        except asyncio.CancelledError as error:
            cancelled = error
    work.result()
    if cancelled is not None:
        raise cancelled


class WalCheckpointer:
    """Own at most one checkpoint worker for the store's writer thread."""

    def __init__(self, path: Path, *, enabled: bool) -> None:
        self._path = path
        self._enabled = enabled
        self._pid = os.getpid()
        self._lock = threading.Lock()
        self._closing = False
        self._thread: threading.Thread | None = None
        self._conn: sqlite3.Connection | None = None
        self._writes_since_checkpoint = 0
        self._last_incomplete = False
        self._last_checkpoint_wal_size = 0

    def schedule(self, wrote: bool) -> None:
        if not self._enabled or not wrote or self._closing or self._pid != os.getpid():
            return
        if (thread := self._thread) is not None:
            if thread.is_alive():
                return
            try:
                thread.join()
            except RuntimeError:
                # A caller can catch KeyboardInterrupt from start() and keep writing.
                pass
            with self._lock:
                if self._thread is thread:
                    self._thread = None
        try:
            size = Path(f"{self._path}-wal").stat().st_size
        except FileNotFoundError:
            size = 0
        if size <= WAL_CHECKPOINT_THRESHOLD_BYTES:
            self._last_incomplete = False
            self._writes_since_checkpoint = self._last_checkpoint_wal_size = 0
            return

        self._writes_since_checkpoint += 1
        grew = size - self._last_checkpoint_wal_size >= WAL_CHECKPOINT_THRESHOLD_BYTES
        if self._last_checkpoint_wal_size and not (
            self._writes_since_checkpoint >= _WAL_RETRY_COMMITS
            or (grew and not self._last_incomplete)
        ):
            return
        self._writes_since_checkpoint = 0
        self._last_checkpoint_wal_size = size
        thread = threading.Thread(
            target=self._run, name="nio-wal-checkpoint", daemon=True
        )
        with self._lock:
            if self._closing:
                return
            self._thread = thread
        try:
            thread.start()
        except Exception:
            # Keep the reference on KeyboardInterrupt: the worker may have started.
            with self._lock:
                if self._thread is thread:
                    self._thread = None
            raise

    def _run(self) -> None:
        with self._lock:
            if self._closing or self._thread is not threading.current_thread():
                return
        conn = None
        try:
            conn = sqlite3.connect(
                str(self._path),
                timeout=0.1,
                isolation_level=None,
                check_same_thread=False,
            )
            with self._lock:
                if self._closing or self._thread is not threading.current_thread():
                    return
                self._conn = conn
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("PRAGMA wal_autocheckpoint=0")
            start = time.monotonic()
            with self._lock:
                if self._closing or self._thread is not threading.current_thread():
                    return
            self._record_result(
                conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone(), start
            )
        except sqlite3.Error:
            self._last_incomplete = True
            if not self._closing:
                logger.warning("Durable WAL checkpoint failed")
        finally:
            if conn is not None:
                with self._lock:
                    if self._conn is conn:
                        self._conn = None
                    conn.close()

    def _record_result(self, row: tuple[int, int, int] | None, start: float) -> None:
        if row is None:
            self._last_incomplete = True
            return
        busy, log_frames, checkpointed_frames = row
        elapsed = time.monotonic() - start
        self._last_incomplete = (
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

    def close(self) -> None:
        if self._pid != os.getpid():
            self._closing = True
            self._thread = None
            self._conn = None
            return
        with self._lock:
            self._closing = True
            thread = self._thread
            if self._conn is not None:
                self._conn.interrupt()
        if thread is not None:
            try:
                thread.join()
            except RuntimeError:
                # If not yet joinable, the thread hasn't entered _run(). A late
                # start sees _closing under the lock before connecting to SQLite.
                pass
        with self._lock:
            self._thread = None
            self._conn = None


@dataclass(slots=True)
class _WriteJob:
    future: asyncio.Future[None] | None
    done: threading.Event = field(default_factory=threading.Event)
    error: BaseException | None = None
    changes: int = 0
    durable_tx: bool = False

    def wait(self) -> None:
        self.done.wait()
        if self.error is not None:
            raise self.error

    def completion(self) -> asyncio.Future[Any]:
        loop = asyncio.get_running_loop()
        if self.future is not None:
            owner = self.future.get_loop()
            if owner is loop:
                return self.future
            if owner.is_running():
                raise RuntimeError(
                    "SQLite commit belongs to another running event loop"
                )
        # Without a running owner, wait for the writer directly.
        return loop.run_in_executor(None, self.done.wait)

    def _finish_future(self) -> None:
        if self.future is None or self.future.done():
            return
        if self.error is None:
            self.future.set_result(None)
        else:
            self.future.set_exception(self.error)
            # The request that submitted this job may have been cancelled.
            self.future.exception()

    def resolve(self) -> None:
        if self.future is None or self.future.done():
            return
        owner = self.future.get_loop()
        if owner.is_closed():
            return
        try:
            current = asyncio.get_running_loop()
        except RuntimeError:
            current = None
        if current is owner:
            self._finish_future()
        else:
            with suppress(RuntimeError):
                owner.call_soon_threadsafe(self._finish_future)


_WriterSQL = Literal["COMMIT", "PRAGMA journal_mode=WAL"] | None
_Settle = Callable[[_WriteJob], None]
_WriteRequest = tuple[
    sqlite3.Connection,
    _WriterSQL,
    _WriteJob,
    _Settle | None,
]


class _SqliteWriter:
    """Borrow the store's connection for SQLite operations that can sync disk."""

    def __init__(self) -> None:
        self._pid = os.getpid()
        self._thread: threading.Thread | None = None
        self._jobs: SimpleQueue[_WriteRequest | None] = SimpleQueue()

    def start(self) -> None:
        if self._pid != os.getpid():
            raise RuntimeError("SQLite writer belongs to another process")
        if self._thread is not None:
            return
        jobs = self._jobs
        thread = threading.Thread(
            target=self._run, args=(jobs,), name="nio-sqlite-writer", daemon=True
        )
        try:
            thread.start()
            self._thread = thread
        except BaseException:
            # A native thread may still enter _run after an interrupted
            # start. Let it exit without touching any replacement jobs.
            jobs.put(None)
            self._jobs = SimpleQueue()
            self._thread = None
            with suppress(RuntimeError):
                thread.join()
            raise

    def submit(
        self,
        conn: sqlite3.Connection,
        sql: _WriterSQL,
        settle: _Settle | None = None,
    ) -> _WriteJob:
        self.start()
        loop = asyncio.get_running_loop() if settle is not None else None
        job = _WriteJob(loop.create_future() if loop is not None else None)
        self._jobs.put((conn, sql, job, settle))
        return job

    def _run(self, jobs: SimpleQueue[_WriteRequest | None]) -> None:
        while (args := jobs.get()) is not None:
            self._execute(*args)
            del args  # Don't retain a finished job (or the loop) while idle.

    def _execute(
        self,
        conn: sqlite3.Connection,
        sql: _WriterSQL,
        job: _WriteJob,
        settle: _Settle | None,
    ) -> None:
        try:
            if sql is None:
                conn.close()
            elif sql == "COMMIT":
                self._commit(conn)
                job.changes = conn.total_changes
            else:
                conn.execute(sql).close()
        except BaseException as error:
            if sql == "COMMIT":
                with suppress(Exception):
                    conn.rollback()
            job.error = error
        finally:
            # The synchronous waiter must not depend on the loop running.
            job.done.set()
            if settle is not None:
                assert job.future is not None
                with suppress(RuntimeError):
                    job.future.get_loop().call_soon_threadsafe(settle, job)

    @staticmethod
    def _commit(conn: sqlite3.Connection) -> None:
        if conn.in_transaction:
            conn.execute("COMMIT").close()

    def stop(self) -> None:
        if self._pid == os.getpid() and self._thread is not None:
            self._jobs.put(None)
            self._thread.join()
        self._thread = None
