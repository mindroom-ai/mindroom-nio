"""Off-loop WAL maintenance for a leased durable database."""

from __future__ import annotations

import asyncio
import errno
import logging
import os
import sqlite3
import threading
import time
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path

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
        self._after_checkpoint = False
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
            self._after_checkpoint = self._last_incomplete = False
            self._writes_since_checkpoint = self._last_checkpoint_wal_size = 0
            return

        self._writes_since_checkpoint += 1
        grew = size - self._last_checkpoint_wal_size >= WAL_CHECKPOINT_THRESHOLD_BYTES
        if self._after_checkpoint and not (
            self._writes_since_checkpoint >= _WAL_RETRY_COMMITS
            or (grew and not self._last_incomplete)
        ):
            return
        self._writes_since_checkpoint = 0
        self._after_checkpoint = True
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


class WalSyncer:
    """Own the WAL descriptor and at most one fsync worker for the store.

    The descriptor stays open from before the first commit that skips its
    fsync until close(). The kernel reports a failed writeback once to each
    descriptor that was open by then, so one opened only to fsync could miss
    the failure it has to report.
    """

    def __init__(self, path: Path, on_failure: Callable[[], None]) -> None:
        self._path = f"{path}-wal"
        self._on_failure = on_failure
        self._pid = os.getpid()
        self._lock = threading.Lock()
        self._closing = False
        self._thread: threading.Thread | None = None
        self._flush: asyncio.Future[None] | None = None
        self._fd: int | None = None
        self._entry_synced = False
        # The kernel may report a lost write only once, so after a failed
        # fsync, of the worker or of close(), no later one may certify these
        # commits.
        self.error: OSError | None = None
        self.error_reported: bool = False
        # Commits that skipped their fsync, and how many a finished fsync
        # covers. A crashed process may have left some in its WAL, which is
        # synced once before the first effect.
        self.commits = int(os.path.exists(self._path))
        self.synced = 0

    @property
    def ready(self) -> bool:
        """Whether the WAL is held open, so that a commit may skip its fsync."""
        return self._fd is not None

    def open(self) -> None:
        """Hold the WAL open once SQLite, which creates it lazily, has."""
        if self._fd is None and not self._closing:
            try:
                self._fd = os.open(self._path, os.O_RDONLY)
            except FileNotFoundError:
                # SQLite has yet to create it, having discarded any it found.
                self.commits = 0
            except OSError:
                # Commits keep their own fsync meanwhile, but only an fsync
                # here covers an inherited WAL.
                if self.synced < self.commits:
                    raise

    def flush(self) -> asyncio.Future[None]:
        """Return the fsync in flight, starting one for every commit so far."""
        if self._flush is None:
            loop = asyncio.get_running_loop()
            flush = self._flush = loop.create_future()
            thread = self._thread = threading.Thread(
                target=self._run,
                args=(loop, flush, self.commits),
                name="nio-wal-fsync",
                daemon=True,
            )
            try:
                thread.start()
            except BaseException:
                # Keep the thread: on KeyboardInterrupt it may have started, and
                # close() joins it. The next caller starts another.
                self._flush = None
                raise
        return self._flush

    def _run(
        self, loop: asyncio.AbstractEventLoop, flush: asyncio.Future[None], commits: int
    ) -> None:
        with self._lock:
            if not self._closing and self._thread is threading.current_thread():
                self._fsync(commits)
        # Without a running loop nothing waits, and close() reports a failure.
        with suppress(RuntimeError):
            loop.call_soon_threadsafe(self._settle, flush)

    def _fsync(self, commits: int) -> None:
        assert self._fd is not None
        try:
            if not self._entry_synced:
                # SQLite syncs the WAL's directory entry only with its own first
                # fsync of the WAL. Like SQLite, carry on if that fails.
                with suppress(OSError):
                    directory = os.open(os.path.dirname(self._path), os.O_RDONLY)
                    try:
                        os.fsync(directory)
                    finally:
                        os.close(directory)
                self._entry_synced = True
            held, wal = os.fstat(self._fd), os.stat(self._path)
            if (held.st_dev, held.st_ino) != (wal.st_dev, wal.st_ino):
                raise OSError(errno.ESTALE, "durable WAL was replaced")
            os.fsync(self._fd)
        except OSError as error:
            self.error = error
        else:
            self.synced = commits

    def _settle(self, flush: asyncio.Future[None]) -> None:
        if self._flush is flush:
            self._flush = None
        if self.error is None:
            # Waiters check again: a commit may have followed, or close().
            flush.set_result(None)
            return
        # A close() that came first raised this to its own caller as well.
        flush.set_exception(self.error)
        # Mark the future's exception retrieved even if all waiters cancelled.
        # That does not count as reporting the error to a caller.
        flush.exception()
        self.close(sync=False)
        self._on_failure()

    def close(self, *, sync: bool = True) -> None:
        """Join the worker and close the descriptor.

        With ``sync``, fsync what the worker left unsynced, and raise the
        OSError of that fsync or of the worker's.
        """
        forked = self._pid != os.getpid()
        if not forked:
            with self._lock:
                self._closing = True
            if self._thread is not None:
                try:
                    self._thread.join()
                except RuntimeError:
                    # Not yet joinable: a late start sees _closing under the lock.
                    pass
        self._closing = True
        self._thread = None
        if self._fd is None:
            return
        try:
            if (
                sync
                and not forked
                and self.error is None
                and self.synced < self.commits
            ):
                # A reader can keep SQLite's final checkpoint from syncing the WAL.
                self._fsync(self.commits)
        finally:
            os.close(self._fd)
            self._fd = None
        if sync and self.error is not None:
            self.error_reported = True
            raise self.error
