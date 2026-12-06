import copy
import logging
import os
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier

import pytest
from helpers import faker
from peewee import Index, Model, SqliteDatabase, Table, TextField

from nio.crypto import (
    InboundGroupSession,
    OlmAccount,
    OlmDevice,
    OutboundGroupSession,
    OutboundSession,
    OutgoingKeyRequest,
    TrustState,
)
from nio.exceptions import LocalProtocolError, OlmTrustError
from nio.store import (
    DefaultStore,
    Ed25519Key,
    EncryptedRooms,
    Key,
    KeyStore,
    MatrixStore,
    SqliteMemoryStore,
    SqliteStore,
)

BOB_ID = "@bob:example.org"
BOB_DEVICE = "AGMTSWVYML"
BOB_CURVE = "T9tOKF+TShsn6mk1zisW2IBsBbTtzDNvw99RBFMJOgI"
BOB_ONETIME = "6QlQw3mGUveS735k/JDaviuoaih5eEi6S1J65iHjfgU"

TEST_ROOM = "!test:example.org"
TEST_ROOM_2 = "!test2:example.org"
TEST_FORWARDING_CHAIN = [BOB_CURVE, BOB_ONETIME]


class IndexedRecord(Model):
    key = TextField(unique=True, column_name="lookup_key")
    namespace = TextField(index=True)
    value = TextField()

    class Meta:
        indexes = ((("namespace", "value"), True),)


IndexedRecord.add_index(Index("lookup by value", "indexedrecord", ("value",)))


class IndexedStore(SqliteStore):
    models = SqliteStore.models + [IndexedRecord]


@pytest.fixture
def matrix_store(tempdir):
    return MatrixStore("ephemeral", "DEVICEID", tempdir)


@pytest.fixture
def store(tempdir):
    store = DefaultStore("ephemeral", "DEVICEID", tempdir)
    account = OlmAccount()
    store.save_account(account)
    return store


@pytest.fixture
def sqlstore(tempdir):
    store = SqliteStore("ephemeral", "DEVICEID", tempdir)
    account = OlmAccount()
    store.save_account(account)
    return store


@pytest.fixture
def sqlmemorystore():
    store = SqliteMemoryStore("ephemeral", "DEVICEID")
    account = OlmAccount()
    store.save_account(account)
    return store


def test_disk_store_uses_fast_secure_delete(sqlstore):
    """Recovery-row pruning must not force avoidable page writes."""
    cursor = sqlstore.database.execute_sql("PRAGMA secure_delete")

    assert cursor.fetchone() == (2,)


@pytest.mark.parametrize(
    "store_class", [MatrixStore, SqliteStore, DefaultStore, IndexedStore]
)
@pytest.mark.parametrize("version_offset", [0, 1])
def test_reopen_current_schema_without_ddl(
    tmp_path, caplog, store_class, version_offset
):
    args = (BOB_ID, BOB_DEVICE, str(tmp_path))
    version = store_class.store_version + version_offset
    with closing(store_class(*args).database) as database:
        database.execute_sql("UPDATE storeversion SET version = ?", (version,))

    with (
        caplog.at_level(logging.DEBUG, logger="peewee"),
        closing(store_class(*args).database) as database,
    ):
        assert not any(
            ddl in caplog.text
            for ddl in ("CREATE TABLE", "CREATE INDEX", "CREATE UNIQUE INDEX")
        )
        assert caplog.text.count("sqlite_master WHERE type=? ORDER BY name") == 1
        assert database.execute_sql("SELECT version FROM storeversion").fetchone() == (
            version,
        )


@pytest.mark.parametrize(
    "store_class", [MatrixStore, SqliteStore, DefaultStore, IndexedStore]
)
def test_reopen_repairs_each_missing_index(tmp_path, store_class):
    args = (BOB_ID, BOB_DEVICE, str(tmp_path))
    explicit_indexes = (
        "SELECT name FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL"
    )
    with closing(store_class(*args).database) as database:
        indexes = database.execute_sql(explicit_indexes).fetchall()
    assert indexes

    for (name,) in indexes:
        with closing(store_class(*args).database) as database:
            database.execute_sql(f'DROP INDEX "{name}"')
        with closing(store_class(*args).database) as reopened:
            assert (name,) in reopened.execute_sql(explicit_indexes).fetchall()

    if store_class is IndexedStore:
        with closing(store_class(*args).database) as database:
            for value in ("old", "new"):
                database.execute_sql(
                    "INSERT INTO indexedrecord (lookup_key, namespace, value) VALUES ('key', 'ns', ?) "
                    "ON CONFLICT (lookup_key) DO UPDATE SET value = excluded.value",
                    (value,),
                )
            assert database.execute_sql(
                "SELECT value FROM indexedrecord"
            ).fetchall() == [("new",)]


@pytest.mark.parametrize("model_in_aux", [True, False], ids=["model", "index-only"])
def test_reopen_repairs_attached_schema(tmp_path, model_in_aux):
    class AuxRecord(Model):
        key = TextField(unique=model_in_aux)

        class Meta:
            schema = "aux" if model_in_aux else None

    if not model_in_aux:
        AuxRecord.add_index(
            Index(
                "auxrecord_key",
                Table("auxrecord", schema="aux"),
                ("key",),
                unique=True,
            )
        )

    aux_path = str(tmp_path / "aux.db")

    class AttachedStore(SqliteStore):
        models = SqliteStore.models + [AuxRecord]

        def _create_database(self):
            database = super()._create_database()
            database.attach(aux_path, "aux")
            return database

    args = (BOB_ID, BOB_DEVICE, str(tmp_path))
    with closing(SqliteStore(*args).database) as database:
        # Same names in main must not hide missing objects in aux.
        database.execute_sql("CREATE TABLE main.auxrecord (key TEXT)")
        database.execute_sql(
            "CREATE UNIQUE INDEX main.auxrecord_key ON auxrecord (key)"
        )
        if not model_in_aux:
            database.attach(aux_path, "aux")
            database.execute_sql("CREATE TABLE aux.auxrecord (key TEXT)")

    with closing(AttachedStore(*args).database) as database:
        assert "auxrecord" in database.get_tables(schema="aux")
        indexes = database.get_indexes("auxrecord", schema="aux")
        assert [(i.name, i.unique) for i in indexes] == [("auxrecord_key", True)]


@pytest.mark.parametrize(
    "damage",
    [
        "DROP TABLE devicetruststate",
        "DELETE FROM storeversion",
        "UPDATE storeversion SET version = 1",
        "UPDATE storeversion SET version = 2",
    ],
)
def test_reopen_repairs_incomplete_or_old_schema(tmp_path, caplog, damage):
    args = (BOB_ID, BOB_DEVICE, str(tmp_path))
    with closing(SqliteStore(*args).database) as database:
        database.execute_sql(damage)

    with (
        caplog.at_level(logging.DEBUG, logger="peewee"),
        closing(SqliteStore(*args).database) as database,
    ):
        assert "CREATE TABLE" in caplog.text
        if damage.endswith("= 1"):
            assert 'DROP TABLE IF EXISTS "devicekeys"' in caplog.text
        assert "devicetruststate" in database.get_tables()
        version = database.execute_sql("SELECT version FROM storeversion").fetchone()
        assert version == (SqliteStore.store_version,)


def test_concurrent_encrypted_room_saves_keep_databases_isolated(tmp_path, monkeypatch):
    """Concurrent stores must never borrow another store's model binding."""
    first_path = tmp_path / "first"
    second_path = tmp_path / "second"
    first_path.mkdir()
    second_path.mkdir()
    first_store = SqliteStore("@first:example.org", "FIRST", str(first_path))
    second_store = SqliteStore("@second:example.org", "SECOND", str(second_path))
    first_store.save_account(OlmAccount())
    second_store.save_account(OlmAccount())
    insert_barrier = Barrier(2)
    original_insert_many = EncryptedRooms.insert_many

    def synchronized_insert_many(cls, *args, **kwargs):
        insert_barrier.wait(timeout=5)
        return original_insert_many(*args, **kwargs)

    monkeypatch.setattr(
        EncryptedRooms,
        "insert_many",
        classmethod(synchronized_insert_many),
    )

    with ThreadPoolExecutor(max_workers=2) as executor:
        first_save = executor.submit(
            first_store.save_encrypted_rooms, {"!first:example.org"}
        )
        second_save = executor.submit(
            second_store.save_encrypted_rooms, {"!second:example.org"}
        )
        first_save.result(timeout=10)
        second_save.result(timeout=10)

    assert first_store.load_encrypted_rooms() == {"!first:example.org"}
    assert second_store.load_encrypted_rooms() == {"!second:example.org"}


class ExternalStyleStore(SqliteStore):
    """Match the traditional public no-argument post-init hook."""

    def __post_init__(self):
        super().__post_init__()
        self.external_post_init_ran = True


class TestClass:
    @pytest.fixture(autouse=True)
    def _store_path(self, tempdir):
        self.store_path = tempdir

    @property
    def ephemeral_store(self):
        return MatrixStore("@ephemeral:example.org", "DEVICEID", self.store_path)

    def test_writable_store_uses_pytest_tmp_path(self, tmp_path):
        store = self.ephemeral_store
        assert Path(store.database_path).parent == tmp_path

    def test_external_store_subclass_keeps_no_argument_post_init_hook(self):
        store = ExternalStyleStore("@external:example.org", "DEVICE", self.store_path)
        try:
            assert store.external_post_init_ran is True
        finally:
            store.database.close()

    def test_memory_store_creates_no_filesystem_sidecar(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)

        store = SqliteMemoryStore("@memory:example.org", "DEVICE")
        try:
            assert store.database.database == ":memory:"
            assert tuple(tmp_path.iterdir()) == ()
        finally:
            store.database.close()

    def test_memory_store_opens_from_read_only_working_directory(
        self, tmp_path, monkeypatch
    ):
        read_only = tmp_path / "read-only"
        read_only.mkdir()
        read_only.chmod(0o555)
        monkeypatch.chdir(read_only)
        try:
            store = SqliteMemoryStore("@memory:example.org", "DEVICE")
            store.database.close()
            assert tuple(read_only.iterdir()) == ()
        finally:
            read_only.chmod(0o755)

    @property
    def example_devices(self):
        devices = defaultdict(dict)

        for _ in range(10):
            device = faker.olm_device()
            devices[device.user_id][device.id] = device

        bob_device = OlmDevice(
            BOB_ID, BOB_DEVICE, {"ed25519": BOB_ONETIME, "curve25519": BOB_CURVE}
        )

        devices[BOB_ID][BOB_DEVICE] = bob_device

        return devices

    def copy_store(self, old_store):
        return MatrixStore(old_store.user_id, old_store.device_id, old_store.store_path)

    def _create_ephemeral_account(self):
        store = self.ephemeral_store
        account = OlmAccount()
        store.save_account(account)
        return account

    def test_key(self):
        user_id = faker.mx_id()
        device_id = faker.device_id()
        fp_key = faker.olm_key_pair()["ed25519"]
        key = Ed25519Key(user_id, device_id, fp_key)

        assert key.to_line() == f"{user_id} {device_id} matrix-ed25519 {fp_key}\n"

        loaded_key = Key.from_line(key.to_line())
        assert isinstance(loaded_key, Ed25519Key)

        assert key.user_id == loaded_key.user_id
        assert key.device_id == loaded_key.device_id
        assert key.key == loaded_key.key
        assert key == loaded_key

    def test_key_store(self, tempdir):
        store_path = os.path.join(tempdir, "test_store")
        store = KeyStore(os.path.join(tempdir, "test_store"))
        assert repr(store) == f"KeyStore object, file: {store_path}"

        key = faker.ed25519_key()

        store.add(key)

        assert key == store.get_key(key.user_id, key.device_id)

    def test_key_store_add_invalid(self, tempdir):
        os.path.join(tempdir, "test_store")
        store = KeyStore(os.path.join(tempdir, "test_store"))

        key = faker.ed25519_key()
        store.add(key)

        fake_key = copy.copy(key)
        fake_key.key = "FAKE_KEY"

        with pytest.raises(OlmTrustError):
            store.add(fake_key)

    def test_key_store_check_invalid(self, tempdir):
        os.path.join(tempdir, "test_store")
        store = KeyStore(os.path.join(tempdir, "test_store"))

        key = faker.ed25519_key()
        store.add(key)

        fake_key = copy.copy(key)
        fake_key.key = "FAKE_KEY"

        assert fake_key not in store
        assert key in store

    def test_key_store_add_many(self, tempdir):
        os.path.join(tempdir, "test_store")
        store = KeyStore(os.path.join(tempdir, "test_store"))

        keys = [
            faker.ed25519_key(),
            faker.ed25519_key(),
            faker.ed25519_key(),
            faker.ed25519_key(),
        ]

        store.add_many(keys)

        store2 = KeyStore(os.path.join(tempdir, "test_store"))

        for key in keys:
            assert key in store2

    def test_key_store_remove_many(self, tempdir):
        os.path.join(tempdir, "test_store")
        store = KeyStore(os.path.join(tempdir, "test_store"))

        keys = [
            faker.ed25519_key(),
            faker.ed25519_key(),
            faker.ed25519_key(),
            faker.ed25519_key(),
        ]
        store.add_many(keys)

        for key in keys:
            assert key in store

        store.remove_many(keys)
        store2 = KeyStore(os.path.join(tempdir, "test_store"))

        for key in keys:
            assert key not in store2

    def test_store_opening(self):
        store = self.ephemeral_store
        account = store.load_account()
        assert not account

    def test_store_account_saving(self):
        account = self._create_ephemeral_account()

        store2 = self.ephemeral_store
        loaded_account = store2.load_account()

        assert account.identity_keys == loaded_account.identity_keys

    def test_store_session(self):
        account = self._create_ephemeral_account()
        store = self.ephemeral_store

        session = OutboundSession(account, BOB_CURVE, BOB_ONETIME)
        store.save_session(BOB_CURVE, session)

        store2 = self.ephemeral_store
        session_store = store2.load_sessions()

        loaded_session = session_store.get(BOB_CURVE)

        assert loaded_session
        assert session.id == loaded_session.id

    def test_store_group_session(self):
        account = self._create_ephemeral_account()
        store = self.ephemeral_store

        out_group = OutboundGroupSession()
        in_group = InboundGroupSession(
            out_group.session_key,
            account.identity_keys["ed25519"],
            account.identity_keys["curve25519"],
            TEST_ROOM,
            TEST_FORWARDING_CHAIN,
        )
        store.save_inbound_group_session(in_group)

        store2 = self.ephemeral_store
        session_store = store2.load_inbound_group_sessions()

        loaded_session = session_store.get(
            TEST_ROOM, account.identity_keys["curve25519"], in_group.id
        )

        assert loaded_session
        assert in_group.id == loaded_session.id
        assert sorted(loaded_session.forwarding_chain) == sorted(TEST_FORWARDING_CHAIN)

    def test_store_device_keys(self):
        self._create_ephemeral_account()
        store = self.ephemeral_store

        devices = self.example_devices
        assert len(devices) == 11

        store.save_device_keys(devices)

        store2 = self.ephemeral_store
        device_store = store2.load_device_keys()

        bob_device = device_store[BOB_ID][BOB_DEVICE]
        assert bob_device
        assert bob_device.user_id == BOB_ID
        assert bob_device.id == BOB_DEVICE
        assert bob_device.ed25519 == BOB_ONETIME
        assert bob_device.curve25519 == BOB_CURVE
        assert not bob_device.deleted
        assert len(device_store.users) == 11

    def test_two_stores(self):
        account = self._create_ephemeral_account()
        store = self.ephemeral_store
        loaded_account = store.load_account()
        assert account.identity_keys == loaded_account.identity_keys

        store2 = MatrixStore("ephemeral2", "DEVICEID2", self.store_path)
        assert not store2.load_account()

        loaded_account = store.load_account()
        assert account.identity_keys == loaded_account.identity_keys

    def test_empty_device_keys(self):
        self._create_ephemeral_account()
        store = self.ephemeral_store
        store.save_device_keys({})

    def test_saving_account_twice(self):
        account = self._create_ephemeral_account()
        store = self.ephemeral_store

        session = OutboundSession(account, BOB_CURVE, BOB_ONETIME)
        store.save_session(BOB_CURVE, session)
        store.save_account(account)

        store2 = self.ephemeral_store
        session_store = store2.load_sessions()

        loaded_session = session_store.get(BOB_CURVE)

        assert loaded_session
        assert session.id == loaded_session.id

    def test_encrypted_room_saving(self):
        self._create_ephemeral_account()
        store = self.ephemeral_store
        encrypted_rooms = store.load_encrypted_rooms()

        assert not encrypted_rooms

        store.save_encrypted_rooms([TEST_ROOM])

        store = self.ephemeral_store
        encrypted_rooms = store.load_encrypted_rooms()
        assert TEST_ROOM in encrypted_rooms

    def test_key_request_saving(self):
        self._create_ephemeral_account()
        store = self.ephemeral_store
        key_requests = store.load_outgoing_key_requests()

        assert not key_requests

        request = OutgoingKeyRequest("ABCDF", "ABCDF", TEST_ROOM, "megolm.v1")
        store.add_outgoing_key_request(request)

        store = self.ephemeral_store
        key_requests = store.load_outgoing_key_requests()
        assert "ABCDF" in key_requests.keys()
        assert request == key_requests["ABCDF"]

    def test_new_store_opening(self, matrix_store):
        account = matrix_store.load_account()
        assert not account

    def test_new_store_account_saving(self, matrix_store):
        account = OlmAccount()
        matrix_store.save_account(account)

        store2 = MatrixStore(
            matrix_store.user_id, matrix_store.device_id, matrix_store.store_path
        )
        loaded_account = store2.load_account()

        assert account.identity_keys == loaded_account.identity_keys

    def test_new_store_session(self, store):
        account = store.load_account()

        session = OutboundSession(account, BOB_CURVE, BOB_ONETIME)
        store.save_session(BOB_CURVE, session)

        store2 = self.copy_store(store)
        session_store = store2.load_sessions()

        loaded_session = session_store.get(BOB_CURVE)

        assert loaded_session
        assert session.id == loaded_session.id

    def test_new_store_group_session(self, store):
        account = store.load_account()

        out_group = OutboundGroupSession()
        in_group = InboundGroupSession(
            out_group.session_key,
            account.identity_keys["ed25519"],
            account.identity_keys["curve25519"],
            TEST_ROOM,
            TEST_FORWARDING_CHAIN,
        )
        store.save_inbound_group_session(in_group)

        store2 = self.copy_store(store)
        session_store = store2.load_inbound_group_sessions()

        loaded_session = session_store.get(
            TEST_ROOM, account.identity_keys["curve25519"], in_group.id
        )

        assert loaded_session
        assert in_group.id == loaded_session.id
        assert sorted(loaded_session.forwarding_chain) == sorted(TEST_FORWARDING_CHAIN)

    def test_new_store_device_keys(self, store):
        store.load_account()

        devices = self.example_devices
        assert len(devices) == 11

        store.save_device_keys(devices)

        store2 = self.copy_store(store)
        device_store = store2.load_device_keys()

        # pdb.set_trace()

        bob_device = device_store[BOB_ID][BOB_DEVICE]
        assert bob_device
        assert bob_device.user_id == BOB_ID
        assert bob_device.id == BOB_DEVICE
        assert bob_device.ed25519 == BOB_ONETIME
        assert bob_device.curve25519 == BOB_CURVE
        assert not bob_device.deleted
        assert len(device_store.users) == 11

    def test_new_saving_account_twice(self, store):
        account = store.load_account()

        session = OutboundSession(account, BOB_CURVE, BOB_ONETIME)
        store.save_session(BOB_CURVE, session)
        store.save_account(account)

        store2 = self.copy_store(store)
        session_store = store2.load_sessions()

        loaded_session = session_store.get(BOB_CURVE)

        assert loaded_session
        assert session.id == loaded_session.id

    def test_new_encrypted_room_saving(self, store):
        encrypted_rooms = store.load_encrypted_rooms()

        assert not encrypted_rooms

        store.save_encrypted_rooms([TEST_ROOM])

        store2 = self.copy_store(store)
        encrypted_rooms = store2.load_encrypted_rooms()
        assert TEST_ROOM in encrypted_rooms

    def test_new_encrypted_room_delete(self, store):
        encrypted_rooms = store.load_encrypted_rooms()

        assert not encrypted_rooms

        store.save_encrypted_rooms([TEST_ROOM, TEST_ROOM_2])

        store2 = self.copy_store(store)
        encrypted_rooms = store2.load_encrypted_rooms()
        assert TEST_ROOM in encrypted_rooms
        assert TEST_ROOM_2 in encrypted_rooms

        store.delete_encrypted_room(TEST_ROOM_2)
        store3 = self.copy_store(store2)
        encrypted_rooms = store3.load_encrypted_rooms()
        assert TEST_ROOM in encrypted_rooms
        assert TEST_ROOM_2 not in encrypted_rooms

    def test_new_key_request_saving(self, store):
        key_requests = store.load_outgoing_key_requests()

        assert not key_requests

        request = OutgoingKeyRequest("ABCDF", "ABCDF", TEST_ROOM, "megolm.v1")
        store.add_outgoing_key_request(request)

        store2 = self.copy_store(store)
        key_requests = store2.load_outgoing_key_requests()
        assert "ABCDF" in key_requests.keys()
        assert request == key_requests["ABCDF"]

    def test_db_upgrade(self, tempdir):
        user = "ephemeral"
        device_id = "DEVICE_ID"
        user2 = "alice"
        device_id2 = "ALICE_ID"

        store = MatrixStore(user, device_id, tempdir, database_name="test.db")
        account = OlmAccount()
        session = OutboundSession(account, BOB_CURVE, BOB_ONETIME)
        out_group = OutboundGroupSession()
        in_group = InboundGroupSession(
            out_group.session_key,
            account.identity_keys["ed25519"],
            account.identity_keys["curve25519"],
            TEST_ROOM,
            TEST_FORWARDING_CHAIN,
        )
        devices = self.example_devices
        assert len(devices) == 11

        store.save_account(account)
        store.save_session(BOB_CURVE, session)
        store.save_inbound_group_session(in_group)
        store.save_device_keys(devices)

        store2 = MatrixStore(user2, device_id2, tempdir, database_name="test.db")
        account2 = OlmAccount()
        store2.save_account(account2)
        del store

        store = MatrixStore(user, device_id, tempdir, database_name="test.db")
        loaded_account = store.load_account()

        assert account.identity_keys == loaded_account.identity_keys
        session_store = store.load_sessions()
        loaded_session = session_store.get(BOB_CURVE)
        session_store = store.load_inbound_group_sessions()

        assert loaded_session
        assert session.id == loaded_session.id

        loaded_session = session_store.get(
            TEST_ROOM, account.identity_keys["curve25519"], in_group.id
        )
        device_store = store.load_device_keys()

        # pdb.set_trace()

        assert loaded_session
        assert in_group.id == loaded_session.id
        assert sorted(loaded_session.forwarding_chain) == sorted(TEST_FORWARDING_CHAIN)
        bob_device = device_store[BOB_ID][BOB_DEVICE]
        assert bob_device
        assert bob_device.user_id == BOB_ID
        assert bob_device.id == BOB_DEVICE
        assert bob_device.ed25519 == BOB_ONETIME
        assert bob_device.curve25519 == BOB_CURVE
        assert not bob_device.deleted
        assert len(device_store.users) == 11

    def test_store_versioning(self, store):
        version = store._get_store_version()

        assert version == 10

    def test_sqlitestore_verification(self, sqlstore):
        devices = self.example_devices
        bob_device = devices[BOB_ID][BOB_DEVICE]

        sqlstore.save_device_keys(devices)

        assert not sqlstore.is_device_verified(bob_device)
        assert sqlstore.verify_device(bob_device)
        assert sqlstore.is_device_verified(bob_device)
        assert not sqlstore.verify_device(bob_device)
        assert sqlstore.is_device_verified(bob_device)
        assert sqlstore.unverify_device(bob_device)
        assert not sqlstore.is_device_verified(bob_device)
        assert not sqlstore.unverify_device(bob_device)

    def test_sqlitestore_blacklisting(self, sqlstore):
        devices = self.example_devices
        bob_device = devices[BOB_ID][BOB_DEVICE]

        sqlstore.save_device_keys(devices)

        assert not sqlstore.is_device_blacklisted(bob_device)
        assert sqlstore.blacklist_device(bob_device)
        assert sqlstore.is_device_blacklisted(bob_device)
        assert not sqlstore.is_device_verified(bob_device)
        assert not sqlstore.blacklist_device(bob_device)
        assert sqlstore.unblacklist_device(bob_device)
        assert not sqlstore.is_device_blacklisted(bob_device)
        assert not sqlstore.is_device_verified(bob_device)
        assert not sqlstore.unblacklist_device(bob_device)
        assert sqlstore.blacklist_device(bob_device)
        assert sqlstore.is_device_blacklisted(bob_device)
        assert sqlstore.verify_device(bob_device)
        assert not sqlstore.is_device_blacklisted(bob_device)
        assert sqlstore.is_device_verified(bob_device)

    def test_sqlitememorystore(self, sqlmemorystore):
        devices = self.example_devices
        bob_device = devices[BOB_ID][BOB_DEVICE]
        sqlmemorystore.save_device_keys(devices)

        assert not sqlmemorystore.is_device_verified(bob_device)
        assert sqlmemorystore.verify_device(bob_device)
        assert sqlmemorystore.is_device_verified(bob_device)

    def test_device_deletion(self, store):
        store.load_account()

        devices = self.example_devices
        assert len(devices) == 11

        store.save_device_keys(devices)
        device_store = store.load_device_keys()
        bob_device = device_store[BOB_ID][BOB_DEVICE]
        assert not bob_device.deleted
        bob_device.deleted = True
        store.save_device_keys(device_store)
        device_store = store.load_device_keys()
        bob_device = device_store[BOB_ID][BOB_DEVICE]
        assert bob_device.deleted

    def test_deleting_trusted_device(self, sqlstore):
        devices = self.example_devices
        sqlstore.save_device_keys(devices)

        device_store = sqlstore.load_device_keys()
        bob_device = device_store[BOB_ID][BOB_DEVICE]
        sqlstore.verify_device(bob_device)

        bob_device.deleted = True
        sqlstore.save_device_keys(device_store)
        sqlstore.save_device_keys(devices)

    def test_ignoring_many(self, store):
        devices = self.example_devices

        device_list = [device for d in devices.values() for device in d.values()]

        store.save_device_keys(devices)
        store.ignore_devices(device_list)

        for device in device_list:
            assert store.is_device_ignored(device)

    def test_ignoring_many_sqlite(self, sqlstore):
        devices = self.example_devices

        device_list = [device for d in devices.values() for device in d.values()]

        sqlstore.save_device_keys(devices)
        sqlstore.ignore_devices(device_list)

        for device in device_list:
            assert sqlstore.is_device_ignored(device)

    def test_trust_state_updating_sqlite(self, sqlstore):
        devices = self.example_devices
        bob_device = devices[BOB_ID][BOB_DEVICE]

        device_list = [device for d in devices.values() for device in d.values()]

        sqlstore.save_device_keys(devices)

        assert bob_device.trust_state == TrustState.unset
        sqlstore.verify_device(bob_device)
        assert bob_device.trust_state == TrustState.verified
        sqlstore.unverify_device(bob_device)
        assert bob_device.trust_state == TrustState.unset

        sqlstore.blacklist_device(bob_device)
        assert bob_device.trust_state == TrustState.blacklisted
        sqlstore.unblacklist_device(bob_device)
        assert bob_device.trust_state == TrustState.unset

        sqlstore.ignore_device(bob_device)
        assert bob_device.trust_state == TrustState.ignored
        sqlstore.unignore_device(bob_device)
        assert bob_device.trust_state == TrustState.unset

        sqlstore.ignore_devices(device_list)
        for device in device_list:
            assert device.trust_state == TrustState.ignored

    def test_trust_state_updating_default(self, store):
        devices = self.example_devices
        bob_device = devices[BOB_ID][BOB_DEVICE]

        device_list = [device for d in devices.values() for device in d.values()]

        store.save_device_keys(devices)

        assert bob_device.trust_state == TrustState.unset
        assert not bob_device.verified
        store.verify_device(bob_device)
        assert bob_device.trust_state == TrustState.verified
        assert bob_device.verified
        store.unverify_device(bob_device)
        assert bob_device.trust_state == TrustState.unset
        assert not bob_device.verified

        store.blacklist_device(bob_device)
        assert bob_device.trust_state == TrustState.blacklisted
        assert bob_device.blacklisted
        store.unblacklist_device(bob_device)
        assert bob_device.trust_state == TrustState.unset
        assert not bob_device.blacklisted

        store.ignore_device(bob_device)
        assert bob_device.trust_state == TrustState.ignored
        assert bob_device.ignored
        store.unignore_device(bob_device)
        assert bob_device.trust_state == TrustState.unset
        assert not bob_device.ignored

        store.ignore_devices(device_list)
        for device in device_list:
            assert device.trust_state == TrustState.ignored

    def test_trust_state_loading(self, store):
        devices = self.example_devices
        bob_device = devices[BOB_ID][BOB_DEVICE]
        store.save_device_keys(devices)
        assert not bob_device.verified
        store.verify_device(bob_device)
        assert bob_device.verified

        store2 = DefaultStore(store.user_id, store.device_id, store.store_path)
        loaded_devices = store2.load_device_keys()

        bob_device = loaded_devices[BOB_ID][BOB_DEVICE]

        assert bob_device.verified

    def test_trust_state_loading_sql(self, sqlstore):
        devices = self.example_devices
        bob_device = devices[BOB_ID][BOB_DEVICE]
        sqlstore.save_device_keys(devices)
        assert not bob_device.verified
        sqlstore.verify_device(bob_device)
        assert bob_device.verified

        store2 = SqliteStore(sqlstore.user_id, sqlstore.device_id, sqlstore.store_path)
        loaded_devices = store2.load_device_keys()

        bob_device = loaded_devices[BOB_ID][BOB_DEVICE]

        assert bob_device.verified

    def test_sync_token_loading(self, sqlstore):
        token = "1234"
        sqlstore.save_sync_token(token)
        loaded_token = sqlstore.load_sync_token()
        assert token == loaded_token
