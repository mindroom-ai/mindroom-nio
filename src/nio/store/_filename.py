"""Default filenames shared by SQLite stores and legacy trust sidecars."""

import os


def default_store_filename(user_id: str, device_id: str, suffix: str) -> str:
    """Escape path characters, preserving ordinary POSIX store names."""
    unsafe = "%/\\\0"
    if os.name == "nt":
        # In particular, a colon in a Matrix user ID would open an NTFS stream.
        unsafe += ':<>"|?*' + "".join(map(chr, range(1, 32)))
    stem = "".join(
        f"%{ord(ch):02X}" if ch in unsafe else ch for ch in f"{user_id}_{device_id}"
    )
    return f"{stem}.{suffix}"
