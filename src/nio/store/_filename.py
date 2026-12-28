"""Default filenames shared by SQLite stores and legacy trust sidecars."""

import os
from pathlib import Path

from ..exceptions import LocalProtocolError


def _escape_windows_component(value: str) -> str:
    # Encode uppercase and non-ASCII bytes to avoid filesystem case folding.
    # Escape underscores within each component to keep the separator unambiguous.
    return "".join(
        (
            chr(byte)
            if 0x20 <= byte < 0x7F
            and not 0x41 <= byte <= 0x5A
            and byte not in b'%/\\:<>"|?*_'
            else f"%{byte:02X}"
        )
        for byte in value.encode("utf-8")
    )


def default_store_filename(user_id: str, device_id: str, suffix: str) -> str:
    """Escape path characters, preserving ordinary POSIX store names."""
    if os.name == "nt":
        user = _escape_windows_component(user_id)
        device = _escape_windows_component(device_id)
        return f"{user}_{device}.{suffix}"
    stem = "".join(
        f"%{ord(ch):02X}" if ch in "%/\\\0" else ch for ch in f"{user_id}_{device_id}"
    )
    return f"{stem}.{suffix}"


def checked_store_filename(
    store_path: str | Path, user_id: str, device_id: str, suffix: str
) -> str:
    """Refuse to bypass a differently named legacy POSIX store file."""
    filename = default_store_filename(user_id, device_id, suffix)
    legacy = f"{user_id}_{device_id}.{suffix}"
    # Never probe a legacy name that could traverse outside the store directory.
    if os.name == "nt" or legacy == filename or "/" in legacy or "\0" in legacy:
        return filename
    try:
        (Path(store_path) / legacy).lstat()
    except FileNotFoundError:
        return filename
    raise LocalProtocolError(
        f"legacy POSIX store file {legacy!r} requires migration to {filename!r}; "
        "close all clients using the store, back it up, and rename the legacy "
        "database (and any SQLite companion files) and trust sidecars to use "
        "the escaped basename without overwriting existing files before reopening"
    )
