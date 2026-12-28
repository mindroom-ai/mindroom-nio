"""Exercise Windows filename rules and the stores' actual filesystem I/O."""

import errno
import os
import sys
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest

from nio.crypto import DeviceStore, OlmAccount, OlmDevice, TrustState
from nio.durable.store import DurableStore
from nio.exceptions import LocalProtocolError
from nio.store import DefaultStore, SqliteStore, _filename, _sqlite_lease
from nio.store._filename import default_store_filename
from nio.store._sqlite_lease import FileLease


@pytest.mark.parametrize(
    ("os_name", "user", "escaped"),
    [
        ("posix", "@alice:example.org", ':<>"%2F%5C|?*%25%00\x01\x1f'),
        ("nt", "@alice%3Aexample.org", "%3A%3C%3E%22%2F%5C%7C%3F%2A%25%00%01%1F"),
    ],
)
def test_default_filename_escaping(monkeypatch, os_name, user, escaped):
    monkeypatch.setattr(_filename, "os", SimpleNamespace(name=os_name))
    assert (
        default_store_filename("@alice:example.org", ':<>"/\\|?*%\0\x01\x1f', "db")
        == f"{user}_{escaped}.db"
    )
    assert default_store_filename("@alice:example.org", "DEVICE", "db") == (
        f"{user}_DEVICE.db"
    )
    assert default_store_filename("@alice:example.org", "/", "db") == f"{user}_%2F.db"
    assert (
        default_store_filename("@alice:example.org", "%2F", "db") == f"{user}_%252F.db"
    )


@pytest.mark.parametrize("store_class", [DefaultStore, SqliteStore])
def test_windows_store_names_and_trust_adoption(tmp_path, monkeypatch, store_class):
    monkeypatch.setattr(_filename, "os", SimpleNamespace(name="nt"))
    user_id = "@alice:example.org"
    device_id = "DEV/ICE%"
    stem = "@alice%3Aexample.org_DEV%2FICE%25"
    db_path = tmp_path / f"{stem}.db"
    store = store_class(user_id, device_id, str(tmp_path))
    device = OlmDevice("@bob:example.org", "BOB", OlmAccount().identity_keys)
    devices = DeviceStore()
    devices.add(device)
    with closing(store.database):
        assert Path(store.database_path) == db_path
        assert db_path.is_file()
        store.save_account(OlmAccount())
        store.save_device_keys(devices)
        store.verify_device(device)
        store.ignore_devices([device])
        if store_class is DefaultStore:
            for suffix in ("trusted_devices", "blacklisted_devices", "ignored_devices"):
                assert (tmp_path / f"{stem}.{suffix}").is_file()
            # Closed stores probe through a read-only SQLite URI; literal '%'
            # escapes in the pathname must survive URI decoding.
            store.database.close()
        assert store.is_device_ignored(device)

    with closing(
        DurableStore(
            tmp_path,
            user_id=user_id,
            device_id=device_id,
            consumer_id=UUID(int=1),
            source_store_class=store_class,
        )
    ) as durable:
        assert durable.path == db_path.resolve()
        loaded = durable.matrix.load_device_keys()[device.user_id][device.id]
        assert loaded.trust_state is TrustState.ignored


def test_file_lease_shared_and_exclusive(tmp_path):
    path = tmp_path / "store.db"
    with (
        closing(FileLease(path, exclusive=False)) as first,
        closing(FileLease(path, exclusive=False)),
    ):
        with pytest.raises(LocalProtocolError, match="lease is already held"):
            FileLease(path)
        first.close()
        with pytest.raises(LocalProtocolError, match="lease is already held"):
            FileLease(path)

    with closing(FileLease(path)):
        for exclusive in (True, False):
            with pytest.raises(LocalProtocolError, match="lease is already held"):
                FileLease(path, exclusive=exclusive)

    with closing(FileLease(path, exclusive=False)) as reopened:
        reopened.assert_open()


@pytest.mark.skipif(sys.platform != "win32", reason="requires Win32 lock bindings")
@pytest.mark.parametrize(
    ("error_code", "expected"),
    [(33, LocalProtocolError), (997, LocalProtocolError), (5, OSError)],
)
def test_windows_lease_lock_failure_closes_fd(
    tmp_path, monkeypatch, error_code, expected
):
    import ctypes

    fds = []
    open_fd = os.open

    def record_fd(*args):
        fd = open_fd(*args)
        fds.append(fd)
        return fd

    def fail_lock(*args):
        ctypes.set_last_error(error_code)
        return 0

    with monkeypatch.context() as patches:
        patches.setattr(os, "open", record_fd)
        patches.setattr(_sqlite_lease, "_lock_file_ex", fail_lock)
        with pytest.raises(expected) as caught:
            FileLease(tmp_path / "store.db")
    if expected is OSError:
        assert caught.value.winerror == error_code
    else:
        assert str(caught.value) == "store lifetime lease is already held"
    (fd,) = fds
    with pytest.raises(OSError) as closed:
        os.fstat(fd)
    assert closed.value.errno == errno.EBADF
