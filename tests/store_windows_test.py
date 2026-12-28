"""Exercise Windows filename rules and the stores' actual filesystem I/O."""

import errno
import os
import sys
from contextlib import closing
from pathlib import Path, PurePosixPath, PureWindowsPath
from types import SimpleNamespace
from uuid import UUID

import pytest

from nio._atomic_write import atomic_write
from nio.crypto import DeviceStore, OlmAccount, OlmDevice, TrustState
from nio.durable.store import DurableStore
from nio.exceptions import LocalProtocolError
from nio.store import DefaultStore, SqliteStore, _filename, _sqlite_lease, file_trustdb
from nio.store._filename import checked_store_filename, default_store_filename
from nio.store._sqlite_lease import FileLease
from nio.store.database import _sqlite_read_only_uri


@pytest.mark.skipif(os.name == "nt", reason="requires POSIX filenames")
def test_posix_default_filenames_remain_literal(tmp_path):
    user_id, device_id, suffix = "@team/ops:example.org", "DEV%\\1", "db"
    expected = f"{user_id}_{device_id}.{suffix}"
    assert default_store_filename(user_id, device_id, suffix) == expected
    assert checked_store_filename(tmp_path, user_id, device_id, suffix) == expected
    assert not list(tmp_path.iterdir())


def test_windows_default_filename_escaping(monkeypatch):
    monkeypatch.setattr(_filename, "os", SimpleNamespace(name="nt"))
    user = "@alice:example.org"
    assert default_store_filename(user, ':<>"/\\|?*%\0\x01\x1f', "db") == (
        "@alice%3Aexample.org_%3A%3C%3E%22%2F%5C%7C%3F%2A%25%00%01%1F.db"
    )
    assert default_store_filename(user, "DEVICE", "db") == (
        "@alice%3Aexample.org_%44%45%56%49%43%45.db"
    )
    assert default_store_filename(user, "/", "db") == "@alice%3Aexample.org_%2F.db"
    assert default_store_filename(user, "%2f", "db") == "@alice%3Aexample.org_%252f.db"


@pytest.mark.filterwarnings(
    r"ignore:pathlib.PurePath.as_uri\(\) is deprecated:DeprecationWarning"
)
@pytest.mark.parametrize(
    ("path", "expected"),
    [
        (
            PurePosixPath("/tmp/store%2F #.db"),
            "file:///tmp/store%252F%20%23.db",
        ),
        (
            PureWindowsPath(r"C:\store%2F #.db"),
            "file:///C:/store%252F%20%23.db",
        ),
        (
            PureWindowsPath(r"\\server\share\store%2F #.db"),
            "file:////server/share/store%252F%20%23.db",
        ),
        (
            PureWindowsPath(r"\\?\UNC\server\share\store%2F # café.db"),
            "file:%5C%5C%3F%5CUNC%5Cserver%5Cshare%5Cstore%252F%20%23%20caf%C3%A9.db",
        ),
        (
            PureWindowsPath(r"\\?\C:\store%2F # café.db"),
            "file:%5C%5C%3F%5CC:%5Cstore%252F%20%23%20caf%C3%A9.db",
        ),
    ],
    ids=["posix", "windows-drive", "windows-unc", "verbatim-unc", "verbatim-drive"],
)
def test_sqlite_read_only_uri(path, expected):
    assert _sqlite_read_only_uri(path) == expected + "?mode=ro"


@pytest.mark.skipif(sys.platform != "win32", reason="requires a native Windows path")
def test_closed_windows_store_accepts_verbatim_path(tmp_path):
    store = DefaultStore(
        "@alice:example.org",
        "DEVICE",
        f"\\\\?\\{tmp_path.resolve()}",
        database_name="store%2F # café.db",
    )
    peer = OlmDevice("@bob:example.org", "BOB", OlmAccount().identity_keys)
    with closing(store.database):
        assert store.verify_device(peer)
    assert store.is_device_verified(peer)


@pytest.mark.skipif(os.name == "nt", reason="uses POSIX // paths to emulate a share")
def test_closed_store_accepts_sqlite_unc_uri(tmp_path, monkeypatch):
    store = DefaultStore(
        "@alice:example.org", "DEVICE", str(tmp_path), database_name="store%2F #.db"
    )
    peer = OlmDevice("@bob:example.org", "BOB", OlmAccount().identity_keys)
    with closing(store.database):
        store.verify_device(peer)

    # Simulate Path.as_uri() returning an authority. SQLite must pass //...
    # to its VFS as a path, which maps to our existing file on POSIX.
    path_type = type(tmp_path)
    original_as_uri = path_type.as_uri

    def as_uri(path):
        return original_as_uri(path).replace("file:///", "file://", 1)

    monkeypatch.setattr(path_type, "as_uri", as_uri)
    assert store.is_device_verified(peer)


@pytest.mark.parametrize("store_class", [DefaultStore, SqliteStore])
@pytest.mark.parametrize(
    "device_id",
    ["DEV/ICE%", "A" * 72, "A" * 80],
    ids=["escaped", "long-sidecar", "long"],
)
def test_windows_store_names_and_trust_adoption(
    tmp_path, monkeypatch, store_class, device_id
):
    monkeypatch.setattr(_filename, "os", SimpleNamespace(name="nt"))
    user_id = "@alice:example.org"
    db_path = tmp_path / default_store_filename(user_id, device_id, "db")
    store = store_class(user_id, device_id, str(tmp_path))
    device = OlmDevice("@bob:example.org", "BOB", OlmAccount().identity_keys)
    devices = DeviceStore()
    devices.add(device)
    with closing(store.database):
        assert Path(store.database_path) == db_path
        assert db_path.is_file()
        account = OlmAccount()
        store.save_account(account)
        store.save_device_keys(devices)
        store.verify_device(device)
        store.ignore_devices([device])
        if store_class is DefaultStore:
            for suffix in ("trusted_devices", "blacklisted_devices", "ignored_devices"):
                path = tmp_path / default_store_filename(user_id, device_id, suffix)
                assert path.is_file()
            # Closed stores probe through a read-only SQLite URI; literal '%'
            # escapes in the pathname must survive URI decoding.
            store.database.close()
        assert store.is_device_ignored(device)

    reopened = store_class(user_id, device_id, str(tmp_path))
    with closing(reopened.database):
        assert reopened.load_account().identity_keys == account.identity_keys
        assert reopened.is_device_ignored(device)

    for _ in range(2):  # Adopt, then reopen the durable store.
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
            assert durable.matrix.load_account().identity_keys == account.identity_keys
            loaded = durable.matrix.load_device_keys()[device.user_id][device.id]
            assert loaded.trust_state is TrustState.ignored


def test_windows_default_store_round_trips_utf8_trust_sidecar(tmp_path, monkeypatch):
    if os.name != "nt":
        monkeypatch.setattr(file_trustdb, "os", SimpleNamespace(name="nt"))

    user_id, device_id = "@alice:example.org", "DEVICE"
    peer = OlmDevice("@bob:example.org", "PHONE📱", OlmAccount().identity_keys)
    devices = DeviceStore()
    devices.add(peer)

    store = DefaultStore(user_id, device_id, str(tmp_path))
    with closing(store.database):
        store.save_account(OlmAccount())
        store.save_device_keys(devices)
        assert store.verify_device(peer)

    sidecar = tmp_path / default_store_filename(user_id, device_id, "trusted_devices")
    assert sidecar.read_text(encoding="utf-8") == (
        f"{peer.user_id} {peer.id} matrix-ed25519 {peer.ed25519}\n"
    )

    reopened = DefaultStore(user_id, device_id, str(tmp_path))
    with closing(reopened.database):
        assert reopened.is_device_verified(peer)

    with closing(
        DurableStore(
            tmp_path,
            user_id=user_id,
            device_id=device_id,
            consumer_id=UUID(int=1),
            source_store_class=DefaultStore,
        )
    ) as durable:
        loaded = durable.matrix.load_device_keys()[peer.user_id][peer.id]
        assert loaded.trust_state is TrustState.verified


@pytest.mark.skipif(os.name == "nt", reason="tests legacy POSIX text encoding")
def test_posix_trust_sidecar_preserves_locale_encoding(tmp_path, monkeypatch):
    # Emulate a Latin-1 locale without relying on installed system locales.
    def locale_open(path, *, encoding=None):
        return open(path, encoding="latin-1" if encoding is None else encoding)

    def locale_atomic_write(path, overwrite=False, *, encoding=None):
        return atomic_write(
            path, overwrite, encoding="latin-1" if encoding is None else encoding
        )

    monkeypatch.setattr(file_trustdb, "open", locale_open, raising=False)
    monkeypatch.setattr(file_trustdb, "atomic_write", locale_atomic_write)

    sidecar = tmp_path / "trusted_devices"
    legacy = "@bob:example.org CAFÉ matrix-ed25519 key1\n"
    sidecar.write_bytes(legacy.encode("latin-1"))
    store = file_trustdb.KeyStore(str(sidecar))
    assert store.check(file_trustdb.Ed25519Key("@bob:example.org", "CAFÉ", "key1"))
    assert store.add(file_trustdb.Ed25519Key("@bob:example.org", "ÉCRAN", "key2"))
    expected = legacy + "@bob:example.org ÉCRAN matrix-ed25519 key2\n"
    assert sidecar.read_bytes() == expected.encode("latin-1")


@pytest.mark.parametrize(
    ("left", "right"),
    [
        (("@alice:example.org", "LAPTOP"), ("@alice:example.org", "laptop")),
        (("@alice:example.org", "A" * 80), ("@alice:example.org", "a" + "A" * 79)),
        (("@alice:EXAMPLE.ORG", "laptop"), ("@alice:example.org", "laptop")),
        (("@alice:example.org", "É"), ("@alice:example.org", "é")),
        (("@alice:example.org_x", "y"), ("@alice:example.org", "x_y")),
    ],
)
def test_windows_names_distinct_after_case_folding(monkeypatch, left, right):
    monkeypatch.setattr(_filename, "os", SimpleNamespace(name="nt"))
    assert (
        default_store_filename(*left, "db").casefold()
        != default_store_filename(*right, "db").casefold()
    )


@pytest.mark.skipif(
    sys.platform != "win32", reason="requires a native Windows filesystem"
)
def test_case_folded_device_ids_keep_independent_stores(tmp_path):
    user_id = "@alice:example.org"
    peer = OlmDevice("@bob:example.org", "BOB", OlmAccount().identity_keys)
    devices = DeviceStore()
    devices.add(peer)
    paths = []
    saved_keys = []
    cases = (("LAPTOP", TrustState.ignored), ("laptop", TrustState.verified))
    for device_id, trust_state in cases:
        store = DefaultStore(user_id, device_id, str(tmp_path))
        with closing(store.database):
            paths.append(Path(store.database_path))
            assert store.load_account() is None
            assert not store.is_device_ignored(peer)
            account = OlmAccount()
            saved_keys.append(account.identity_keys)
            store.save_account(account)
            store.save_device_keys(devices)
            if trust_state is TrustState.ignored:
                store.ignore_devices([peer])
            else:
                store.verify_device(peer)

    assert not paths[0].samefile(paths[1])
    for (device_id, trust_state), expected_keys in zip(cases, saved_keys, strict=True):
        with closing(
            DurableStore(
                tmp_path,
                user_id=user_id,
                device_id=device_id,
                consumer_id=UUID(int=1),
                source_store_class=DefaultStore,
            )
        ) as durable:
            assert durable.matrix.load_account().identity_keys == expected_keys
            assert (
                durable.matrix.load_device_keys()[peer.user_id][peer.id].trust_state
                is trust_state
            )


@pytest.mark.parametrize("store_class", [DefaultStore, SqliteStore, DurableStore])
def test_windows_legacy_database_stream_requires_migration(
    tmp_path, monkeypatch, store_class
):
    monkeypatch.setattr(_filename, "os", SimpleNamespace(name="nt"))
    user_id, device_id = "@alice:example.org", "DEVICE"
    legacy = tmp_path / f"{user_id}_{device_id}.db"
    escaped = tmp_path / default_store_filename(user_id, device_id, "db")
    fixture = SqliteStore(user_id, device_id, str(tmp_path), database_name="fixture.db")
    with closing(fixture.database):
        fixture.save_account(OlmAccount())
    original = (tmp_path / "fixture.db").read_bytes()
    # On Windows this is a real NTFS stream, not the unnamed contents of @alice.
    base = tmp_path / "@alice"
    base.touch()
    assert checked_store_filename(tmp_path, user_id, device_id, "db") == escaped.name
    legacy.write_bytes(original)

    def open_store():
        if store_class is DurableStore:
            store = DurableStore(
                tmp_path, user_id=user_id, device_id=device_id, consumer_id=UUID(int=1)
            )
            store.close()
        else:
            store_class(user_id, device_id, str(tmp_path)).database.close()

    with pytest.raises(
        LocalProtocolError, match="legacy Windows store stream .* requires migration"
    ) as caught:
        open_store()
    assert repr(legacy.name) in str(caught.value)
    assert repr(escaped.name) in str(caught.value)
    assert legacy.read_bytes() == original
    assert base.read_bytes() == b""
    assert not escaped.exists()


@pytest.mark.parametrize(
    ("user_id", "device_id"),
    [
        ("C:example.org", "DEVICE"),
        ("@alice:example.org:8448", "DEVICE"),
        ("@alice:example.org", "../DEVICE"),
        ("@alice:example.org", "..\\DEVICE"),
        ("@alice:example.org", "DEV\0ICE"),
    ],
)
def test_windows_does_not_probe_unsafe_legacy_paths(
    tmp_path, monkeypatch, user_id, device_id
):
    monkeypatch.setattr(_filename, "os", SimpleNamespace(name="nt"))

    def unexpected_probe(*args, **kwargs):
        pytest.fail("probed an unsafe legacy path")

    with monkeypatch.context() as probe:
        probe.setattr(Path, "lstat", unexpected_probe)
        probe.setattr(Path, "open", unexpected_probe)
        assert checked_store_filename(tmp_path, user_id, device_id, "db") == (
            default_store_filename(user_id, device_id, "db")
        )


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
