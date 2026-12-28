"""Default filenames shared by SQLite stores and legacy trust sidecars."""

import os
from pathlib import Path

from ..exceptions import LocalProtocolError

_POSIX_UNSAFE = "%/\\\0"
_POSIX_ESCAPED_DIR = "nio-escaped"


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


def _escape_posix_component(value: str) -> str:
    return "".join(
        f"%{ord(ch):02X}" if ch in _POSIX_UNSAFE + "_" else ch for ch in value
    )


def default_store_filename(user_id: str, device_id: str, suffix: str) -> str:
    """Return the relative store filename, preserving ordinary POSIX names."""
    if os.name == "nt":
        user = _escape_windows_component(user_id)
        device = _escape_windows_component(device_id)
        return f"{user}_{device}.{suffix}"
    if any(ch in user_id or ch in device_id for ch in _POSIX_UNSAFE):
        # A flat escaped name could be another device's literal legacy name.
        user = _escape_posix_component(user_id)
        device = _escape_posix_component(device_id)
        return f"{_POSIX_ESCAPED_DIR}/{user}_{device}.{suffix}"
    return f"{user_id}_{device_id}.{suffix}"


def checked_store_filename(
    store_path: str | Path, user_id: str, device_id: str, suffix: str
) -> str:
    """Prepare the escaped directory without bypassing a legacy POSIX file."""
    filename = default_store_filename(user_id, device_id, suffix)
    legacy = f"{user_id}_{device_id}.{suffix}"
    if os.name == "nt" or legacy == filename:
        return filename
    root = Path(store_path)
    # Never probe a legacy name that could traverse outside the store directory.
    if "/" not in legacy and "\0" not in legacy:
        try:
            (root / legacy).lstat()
        except FileNotFoundError:
            pass
        else:
            raise LocalProtocolError(
                f"legacy POSIX store file {legacy!r} requires migration to {filename!r}; "
                f"close all clients using the store, back it up, and create {_POSIX_ESCAPED_DIR!r}. "
                "Move the default-named database (with any SQLite companion files) "
                "and trust sidecars to the escaped paths without overwriting existing files."
            )
    (root / _POSIX_ESCAPED_DIR).mkdir(exist_ok=True)
    return filename
