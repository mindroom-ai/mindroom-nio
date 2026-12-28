"""Default SQLite store and trust sidecar filenames."""

from __future__ import annotations

import hashlib
import os


def _windows_store_filename(user_id: str, device_id: str, suffix: str) -> str:
    digest = hashlib.sha256(f"{user_id}\0{device_id}".encode()).hexdigest()[:32]
    return f"{digest}.{suffix}"


def default_store_filename(user_id: str, device_id: str, suffix: str) -> str:
    """Return the default store filename for one Matrix user and device.

    On POSIX this keeps the historical ``{user_id}_{device_id}.{suffix}`` name.
    On Windows Matrix IDs contain ``:``, which creates NTFS alternate data
    streams, so use a deterministic filesystem-safe digest instead.
    """
    if os.name != "nt":
        return f"{user_id}_{device_id}.{suffix}"
    return _windows_store_filename(user_id, device_id, suffix)
