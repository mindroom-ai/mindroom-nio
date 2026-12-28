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
from nio.store import DefaultStore, MatrixStore, SqliteStore, _filename, _sqlite_lease
from nio.store._filename import checked_store_filename, default_store_filename
from nio.store._sqlite_lease import FileLease


@pytest.mark.parametrize(
    ("os_name", "user", "device", "escaped", "directory"),
    [
        (
            "posix",
            "@alice:example.org",
            "DEVICE",
            ':<>"%2F%5C|?*%25%00\x01\x1f',
            "nio-escaped/",
        ),
        (
            "nt",
            "@alice%3Aexample.org",
            "%44%45%56%49%43%45",
            "%3A%3C%3E%22%2F%5C%7C%3F%2A%25%00%01%1F",
            "",
        ),
    ],
)
def test_default_filename_escaping(
    monkeypatch, os_name, user, device, escaped, directory
):
    monkeypatch.setattr(_filename, "os", SimpleNamespace(name=os_name))
    assert (
        default_store_filename("@alice:example.org", ':<>"/\\|?*%\0\x01\x1f', "db")
        == f"{directory}{user}_{escaped}.db"
    )
    assert default_store_filename("@alice:example.org", "DEVICE", "db") == (
        f"{user}_{device}.db"
    )
    assert (
        default_store_filename("@alice:example.org", "/", "db")
        == f"{directory}{user}_%2F.db"
    )
    assert default_store_filename("@alice:example.org", "%2f", "db") == (
        f"{directory}{user}_%252f.db"
    )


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


@pytest.mark.parametrize(
    "device_ids",
    [
        pytest.param(
            ("LAPTOP", "laptop"),
            marks=pytest.mark.skipif(
                sys.platform != "win32", reason="requires a native Windows filesystem"
            ),
            id="windows-case-folding",
        ),
        pytest.param(
            ("DEV%1", "DEV%251"),
            marks=pytest.mark.skipif(
                os.name != "posix", reason="requires POSIX filename rules"
            ),
            id="posix-escape-overlap",
        ),
    ],
)
def test_devices_keep_independent_stores(tmp_path, device_ids):
    user_id = "@alice:example.org"
    peer = OlmDevice("@bob:example.org", "BOB", OlmAccount().identity_keys)
    devices = DeviceStore()
    devices.add(peer)
    paths = []
    saved_keys = []
    cases = list(
        zip(device_ids, (TrustState.ignored, TrustState.verified), strict=True)
    )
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


@pytest.mark.skipif(os.name != "posix", reason="requires legacy POSIX filenames")
@pytest.mark.parametrize(
    "store_class", [MatrixStore, DefaultStore, SqliteStore, DurableStore]
)
@pytest.mark.parametrize(
    ("user_id", "device_id", "symlink"),
    [
        ("@alice:example.org", "DEV%1", False),
        ("@alice:example.org", "DEV\\1", False),
        ("@eng/team:example.org", "DEVICE", False),
        pytest.param("@alice:example.org", "DEV%1", True, id="external-symlink"),
    ],
)
def test_legacy_posix_database_requires_migration(
    tmp_path, store_class, user_id, device_id, symlink
):
    root = tmp_path / "store"
    legacy_name = f"{user_id}_{device_id}.db"
    legacy = root / legacy_name
    legacy.parent.mkdir(parents=True)
    escaped = root / default_store_filename(user_id, device_id, "db")
    target = tmp_path / "external.db" if symlink else legacy
    if symlink:
        legacy.symlink_to(target)
    old_store = SqliteStore(user_id, device_id, str(root), database_name=str(target))
    account = OlmAccount()
    with closing(old_store.database):
        old_store.save_account(account)
    original = target.read_bytes()

    def open_store():
        if store_class is DurableStore:
            return DurableStore(
                root, user_id=user_id, device_id=device_id, consumer_id=UUID(int=1)
            )
        return store_class(user_id, device_id, str(root))

    with pytest.raises(
        LocalProtocolError, match="legacy POSIX store file .* requires migration"
    ) as caught:
        open_store()
    assert repr(legacy_name) in str(caught.value)
    assert repr(str(escaped.relative_to(root))) in str(caught.value)
    assert legacy.is_symlink() is symlink
    assert target.read_bytes() == original
    assert not escaped.exists()

    escaped.parent.mkdir(exist_ok=True)
    legacy.rename(escaped)
    store = open_store()
    if store_class is DurableStore:
        with closing(store):
            assert store.matrix.load_account().identity_keys == account.identity_keys
    else:
        with closing(store.database):
            assert store.load_account().identity_keys == account.identity_keys


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX paths and symlinks")
def test_posix_legacy_paths_outside_store_are_ignored(tmp_path):
    root = tmp_path / "store"
    root.mkdir()
    outside = tmp_path / "team:example.org_DEVICE.db"
    outside.write_bytes(b"outside the store")
    (root / "@eng").symlink_to(tmp_path, target_is_directory=True)

    for user_id in (
        "@eng/team:example.org",
        "../team:example.org",
        f"{tmp_path}/team:example.org",
    ):
        assert checked_store_filename(root, user_id, "DEVICE", "db") == (
            default_store_filename(user_id, "DEVICE", "db")
        )
    assert outside.read_bytes() == b"outside the store"


@pytest.mark.skipif(os.name != "posix", reason="requires legacy POSIX filenames")
@pytest.mark.parametrize("adopt", [False, True])
@pytest.mark.parametrize("symlink", [False, True], ids=["regular", "external-symlink"])
def test_legacy_posix_trust_sidecar_requires_migration_with_custom_db(
    tmp_path, adopt, symlink
):
    root = tmp_path / "store"
    root.mkdir()
    user_id, device_id = "@alice:example.org", "DEV%1"
    peer = OlmDevice("@bob:example.org", "BOB", OlmAccount().identity_keys)
    devices = DeviceStore()
    devices.add(peer)
    store = DefaultStore(user_id, device_id, str(root), database_name="custom.db")
    with closing(store.database):
        store.save_account(OlmAccount())
        store.save_device_keys(devices)
        store.verify_device(peer)
    escaped = root / default_store_filename(user_id, device_id, "trusted_devices")
    legacy = root / f"{user_id}_{device_id}.trusted_devices"
    if symlink:
        target = escaped.rename(tmp_path / "external.trusted_devices")
        legacy.symlink_to(target)
    else:
        escaped.rename(legacy)

    def open_store():
        if adopt:
            return DurableStore(
                root,
                user_id=user_id,
                device_id=device_id,
                consumer_id=UUID(int=1),
                database_name="custom.db",
                source_store_class=DefaultStore,
            )
        return DefaultStore(user_id, device_id, str(root), database_name="custom.db")

    with pytest.raises(
        LocalProtocolError, match="legacy POSIX store file .* requires migration"
    ):
        open_store()
    assert not escaped.exists()
    assert legacy.is_symlink() is symlink
    legacy.rename(escaped)
    store = open_store()
    if adopt:
        with closing(store):
            assert store.matrix.load_device_keys()[peer.user_id][peer.id].verified
    else:
        with closing(store.database):
            assert store.is_device_verified(peer)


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
