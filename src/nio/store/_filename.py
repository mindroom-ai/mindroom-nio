"""Default filenames shared by SQLite stores and legacy trust sidecars."""

import os
from hashlib import sha256
from pathlib import Path

from ..exceptions import LocalProtocolError

# The longest suffix is .blacklisted_devices (longer than the lease and SQLite suffixes).
_WINDOWS_STEM_LIMIT = 255 - len(".blacklisted_devices")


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
    """Return the relative store filename, preserving literal POSIX names."""
    if os.name == "nt":
        user = _escape_windows_component(user_id)
        device = _escape_windows_component(device_id)
        stem = f"{user}_{device}"
        if len(stem) > _WINDOWS_STEM_LIMIT:
            # Regular stems always contain an underscore. This fallback doesn't,
            # so it cannot alias a regular stem, even under case folding.
            stem = "~" + sha256(stem.encode("ascii")).hexdigest()
        return f"{stem}.{suffix}"
    return f"{user_id}_{device_id}.{suffix}"


def _check_windows_legacy_stream(root: Path, legacy: str, filename: str) -> None:
    # Probe only a single Matrix-style base:stream name, never a drive, path,
    # or explicit stream type. Checking the base file would miss named streams.
    base, colon, stream = legacy.partition(":")
    if (
        not base.startswith("@")
        or not colon
        or ":" in stream
        or any(ch in '/\\<>"|?*' or ord(ch) < 32 for ch in legacy)
    ):
        return
    try:
        (root / base).lstat()
        with (root / legacy).open("rb"):
            pass
    except FileNotFoundError:
        return
    raise LocalProtocolError(
        f"legacy Windows store stream {legacy!r} requires migration to {filename!r}; "
        "close all clients, back up the store including its streams, and verify "
        "the legacy data belongs to this account and device before copying the "
        "stream contents to the escaped filename without overwriting existing data. "
        "Migrate any SQLite companion streams and trust streams as well, then "
        "remove only the migrated streams, not their host file."
    )


def checked_store_filename(
    store_path: str | Path, user_id: str, device_id: str, suffix: str
) -> str:
    """Return the default name without bypassing a legacy Windows stream."""
    filename = default_store_filename(user_id, device_id, suffix)
    if os.name == "nt":
        legacy = f"{user_id}_{device_id}.{suffix}"
        if legacy != filename:
            _check_windows_legacy_stream(Path(store_path), legacy, filename)
    return filename
