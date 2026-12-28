"""Opening-time coordination for ordinary and durable SQLite stores."""

from __future__ import annotations

import os
import sqlite3
import sys
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

from peewee import SqliteDatabase

from ..exceptions import LocalProtocolError

if sys.platform == "win32":
    import ctypes
    import msvcrt
    from ctypes import wintypes

    class _Overlapped(ctypes.Structure):
        _fields_ = [
            ("Internal", ctypes.c_size_t),
            ("InternalHigh", ctypes.c_size_t),
            # Use the offset pair of the OVERLAPPED union, not its Pointer member.
            ("Offset", wintypes.DWORD),
            ("OffsetHigh", wintypes.DWORD),
            ("hEvent", wintypes.HANDLE),
        ]

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _lock_file_ex = _kernel32.LockFileEx
    _lock_file_ex.argtypes = (
        wintypes.HANDLE,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.POINTER(_Overlapped),
    )
    _lock_file_ex.restype = wintypes.BOOL
    _unlock_file_ex = _kernel32.UnlockFileEx
    _unlock_file_ex.argtypes = (
        wintypes.HANDLE,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.POINTER(_Overlapped),
    )
    _unlock_file_ex.restype = wintypes.BOOL

    _LOCKFILE_FAIL_IMMEDIATELY = 0x1
    _LOCKFILE_EXCLUSIVE_LOCK = 0x2
    _ERROR_LOCK_VIOLATION = 33
    _ERROR_IO_PENDING = 997


class FileLease:
    """Lifetime sidecar lock; live database path replacement is unsupported."""

    def __init__(self, database_path: Path, *, exclusive: bool = True) -> None:
        if sys.platform != "win32":
            try:
                import fcntl
            except ImportError as error:
                raise LocalProtocolError(
                    "store filesystem ownership requires fcntl support"
                ) from error
        self.pid = os.getpid()
        self.fd = os.open(
            f"{database_path.resolve()}.ingest.lock",
            os.O_CREAT | os.O_RDWR | getattr(os, "O_BINARY", 0),
            0o600,
        )
        try:
            if sys.platform == "win32":
                flags = _LOCKFILE_FAIL_IMMEDIATELY
                if exclusive:
                    flags |= _LOCKFILE_EXCLUSIVE_LOCK
                handle = msvcrt.get_osfhandle(self.fd)
                offset = _Overlapped()
                if not _lock_file_ex(handle, flags, 0, 1, 0, ctypes.byref(offset)):
                    error_code = ctypes.get_last_error()
                    if error_code in (_ERROR_LOCK_VIOLATION, _ERROR_IO_PENDING):
                        raise LocalProtocolError("store lifetime lease is already held")
                    raise ctypes.WinError(error_code)
            else:
                mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
                fcntl.flock(self.fd, mode | fcntl.LOCK_NB)
        except BaseException as error:
            os.close(self.fd)
            self.fd = -1
            if sys.platform != "win32" and isinstance(error, BlockingIOError):
                raise LocalProtocolError(
                    "store lifetime lease is already held"
                ) from error
            raise

    def assert_open(self) -> None:
        if self.fd < 0 or self.pid != os.getpid():
            raise LocalProtocolError(
                "store lease is closed or belongs to another process"
            )

    def close(self) -> None:
        if self.fd >= 0:
            try:
                if sys.platform == "win32":
                    handle = msvcrt.get_osfhandle(self.fd)
                    _unlock_file_ex(handle, 0, 1, 0, ctypes.byref(_Overlapped()))
            finally:
                os.close(self.fd)
                self.fd = -1


def check_ordinary_database(connection: sqlite3.Connection) -> None:
    marker = connection.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' "
        "AND name COLLATE NOCASE IN ('NioIngestMeta', 'NioDurableMeta')"
    ).fetchone()
    if marker is not None:
        if marker[0].lower() == "niodurablemeta":
            raise LocalProtocolError("this database requires a durable sync session")
        raise LocalProtocolError(
            "unmerged ingestion format requires explicit replacement"
        )


# A failed final close (for example GC on another thread) must retain exclusion
# until process exit. Supported explicit closes normally release immediately.
_DEFERRED_LEASES: list[FileLease] = []


class _LeasedConnection(sqlite3.Connection):
    def __init__(self, *args: Any, lease: FileLease, **kwargs: Any) -> None:
        self._lease: FileLease | None = lease
        super().__init__(*args, **kwargs)

    def close(self) -> None:
        super().close()
        if self._lease is not None:
            self._lease.close()
            self._lease = None

    def __del__(self) -> None:
        try:
            self.close()
        except sqlite3.Error:
            lease = getattr(self, "_lease", None)
            if lease is not None:
                _DEFERRED_LEASES.append(lease)
                self._lease = None


class LeasedSqliteDatabase(SqliteDatabase):
    """One shared lease per physical connection, checked again on reconnect."""

    if TYPE_CHECKING:
        _timeout: float

        def _add_conn_hooks(self, connection: sqlite3.Connection) -> None: ...

    def _connect(self) -> sqlite3.Connection:
        lease = FileLease(Path(self.database), exclusive=False)
        try:
            connection = sqlite3.connect(
                self.database,
                timeout=self._timeout,
                isolation_level=None,
                **{
                    **self.connect_params,
                    "factory": partial(_LeasedConnection, lease=lease),
                },
            )
        except BaseException:
            lease.close()
            raise
        try:
            # Check before hooks: even PRAGMA writes must not touch an adopted DB.
            check_ordinary_database(connection)
            self._add_conn_hooks(connection)
        except BaseException:
            connection.close()
            raise
        return connection
