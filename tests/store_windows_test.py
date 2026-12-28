import os
import re
from contextlib import closing
from pathlib import Path
from uuid import UUID

import pytest

from nio.crypto import DeviceStore, OlmAccount, OlmDevice, TrustState
from nio.durable.store import DurableStore
from nio.exceptions import LocalProtocolError
from nio.store import DefaultStore, SqliteStore
from nio.store._filename import _windows_store_filename, default_store_filename
from nio.store._sqlite_lease import FileLease

USER, PEER = "@alice:example.org", "@bob:example.org"


def test_windows_store_filename():
    device_ids = ("LAPTOP", "laptop", ":/\\%" + "A" * 255)
    names = {_windows_store_filename(USER, device_id, "db") for device_id in device_ids}
    assert len(names) == len(device_ids)
    assert all(re.fullmatch(r"[0-9a-f]{32}\.db", name) for name in names)


def test_default_store_filename():
    expected = f"{USER}_LAPTOP.db"
    if os.name == "nt":
        expected = _windows_store_filename(USER, "LAPTOP", "db")
    assert default_store_filename(USER, "LAPTOP", "db") == expected


def test_file_lease_shared_and_exclusive(tmp_path):
    path = tmp_path / "store.db"
    for exclusive in (False, True):
        with closing(FileLease(path, exclusive=exclusive)):
            if not exclusive:
                with closing(FileLease(path, exclusive=False)) as shared:
                    shared.assert_open()
            for requested in (False, True) if exclusive else (True,):
                with pytest.raises(LocalProtocolError, match="lease is already held"):
                    FileLease(path, exclusive=requested)


@pytest.mark.parametrize("store_class", [DefaultStore, SqliteStore])
def test_stores_separate_case_folded_devices_and_adopt(tmp_path, store_class):
    if os.name != "nt":
        (tmp_path / "CASE_CHECK").touch()
        if (tmp_path / "case_check").exists():
            pytest.skip("historical POSIX filenames require case-sensitive storage")
    cases = (
        ("LAPTOP", store_class.verify_device, TrustState.verified),
        ("laptop", store_class.ignore_device, TrustState.ignored),
    )
    keys, paths = OlmAccount().identity_keys, []
    for device_id, mark_trust, _ in cases:
        store = store_class(USER, device_id, str(tmp_path))
        with closing(store.database):
            paths.append(Path(store.database_path))
            peer = OlmDevice(PEER, "PHONE", keys)
            devices = DeviceStore()
            devices.add(peer)
            store.save_account(OlmAccount())
            store.save_device_keys(devices)
            assert mark_trust(store, peer)
    assert not paths[0].samefile(paths[1])
    for (device_id, _, trust), path in zip(cases, paths, strict=True):
        with closing(
            DurableStore(
                tmp_path,
                user_id=USER,
                device_id=device_id,
                consumer_id=UUID(int=1),
                source_store_class=store_class,
            )
        ) as durable:
            assert durable.path == path.resolve()
            loaded = durable.matrix.load_device_keys()[PEER]["PHONE"]
            assert loaded.trust_state is trust
