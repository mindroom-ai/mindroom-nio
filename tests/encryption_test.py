import copy
import json
import time
from datetime import datetime, timedelta
from pathlib import Path
from shutil import copyfile
from uuid import UUID

import pytest
import vodozemac
from helpers import faker

from nio._compat import package_installed
from nio.crypto import (
    DeviceStore,
    GroupSessionStore,
    InboundGroupSession,
    Olm,
    OlmAccount,
    OlmDevice,
    OutboundGroupSession,
    OutboundSession,
    OutgoingKeyRequest,
    Session,
    SessionStore,
    TrustState,
)
from nio.crypto.sessions import derive_pickle_key
from nio.events import (
    DummyEvent,
    ForwardedRoomKeyEvent,
    MegolmEvent,
    OlmEvent,
    RoomKeyEvent,
    RoomKeyRequest,
    RoomKeyRequestCancellation,
    RoomMemberEvent,
    RoomMessageText,
    ToDeviceEvent,
    UnknownBadEvent,
    UnknownToDeviceEvent,
)
from nio.exceptions import EncryptionError, GroupEncryptionError, OlmTrustError
from nio.client.base_client import _SyncItem
from nio.durable.codec import freeze_event, restore_event
from nio.durable.model import decode_records, encode_records
from nio.durable.store import DurableStore
from nio.responses import KeysClaimResponse, KeysQueryResponse, KeysUploadResponse
from nio.store import (
    DefaultStore,
    Ed25519Key,
    Key,
    KeyStore,
    SqliteMemoryStore,
    SqliteStore,
)
from nio.store._filename import default_store_filename

AliceId = "@alice:example.org"
Alice_device = "ALDEVICE"

BobId = "@bob:example.org"
Bob_device = "BOBDEVICE"

MaloryId = "@malory:example.org"
Malory_device = "MALORYDEVICE"

PICKLE_KEY = "DEFAULT_KEY"
TEST_ROOM = "!test_room"

ENCRYPTION_FIXTURES = Path(__file__).parent / "data" / "encryption"


@pytest.fixture
def olm_account(tempdir):
    return Olm(
        faker.mx_id(), faker.device_id(), DefaultStore("ephemeral", "DEVICEID", tempdir)
    )


@pytest.fixture
def bob_account(tempdir):
    return Olm(
        faker.mx_id(), faker.device_id(), DefaultStore("ephemeral", "DEVICEID", tempdir)
    )


@pytest.fixture
def alice_account_pair(tempdir):
    first_device_id = faker.device_id()
    second_device_id = faker.device_id()

    first = Olm(
        AliceId, faker.device_id(), DefaultStore(AliceId, first_device_id, tempdir)
    )

    second = Olm(
        AliceId, faker.device_id(), DefaultStore(AliceId, second_device_id, tempdir)
    )

    first_device = OlmDevice(
        first.user_id, first.device_id, first.account.identity_keys
    )
    second_device = OlmDevice(
        second.user_id, second.device_id, second.account.identity_keys
    )

    first.device_store.add(second_device)
    second.device_store.add(first_device)

    first.verify_device(second_device)
    second.verify_device(first_device)

    return (first, second)


class TestClass:
    @pytest.fixture(autouse=True)
    def _store_path(self, tempdir):
        self.store_path = tempdir

    @staticmethod
    def _load_response(filename):
        return json.loads(Path(filename).read_bytes())

    def _get_store(self, user_id, device_id, pickle_key=""):
        database_name = default_store_filename(user_id, device_id, "db")
        source = ENCRYPTION_FIXTURES / f"{user_id}_{device_id}.db"
        target = Path(self.store_path) / database_name

        if source.exists() and not target.exists():
            copyfile(source, target)

        return DefaultStore(user_id, device_id, self.store_path, pickle_key)

    @staticmethod
    def olm_message_to_event(message_dict, recipient, sender):
        olm_content = message_dict["messages"][recipient.user_id][recipient.device_id]

        return {
            "sender": sender.user_id,
            "type": "m.room.encrypted",
            "content": olm_content,
        }

    @property
    def ephemeral_olm(self):
        user_id = "@ephemeral:localhost"
        device_id = "DEVICEID"
        return Olm(user_id, device_id, self._get_store(user_id, device_id))

    def test_new_account_creation(self):
        olm = self.ephemeral_olm
        assert isinstance(olm.account, OlmAccount)
        assert isinstance(olm.account._account, vodozemac.Account)

    def _load(self, user_id, device_id, pickle_key=""):
        return Olm(user_id, device_id, self._get_store(user_id, device_id, pickle_key))

    def test_account_loading(self):
        olm = self._load("example", "DEVICEID", PICKLE_KEY)
        assert isinstance(olm.account, OlmAccount)
        assert isinstance(olm.account._account, vodozemac.Account)
        assert (
            olm.account.identity_keys["curve25519"]
            == "Xjuu9d2KjHLGIHpCOCHS7hONQahapiwI1MhVmlPlCFM"
        )
        assert (
            olm.account.identity_keys["ed25519"]
            == "FEfrmWlasr4tcMtbNX/BU5lbdjmpt3ptg8ApTD8YAh4"
        )

    @pytest.mark.parametrize("version", ["v2", "v4"])
    def test_account_pickle_upgrade_from_libolm(self, tempdir, version):
        user_id = "example"
        device_id = "DEVICEID"
        version_name = f"libolm_account_pickle_{version}"

        source = ENCRYPTION_FIXTURES / f"{user_id}_{device_id}.{version_name}.db"
        target = Path(tempdir) / default_store_filename(user_id, device_id, "db")
        copyfile(source, target)

        # libolm pickle format
        store = DefaultStore(user_id, device_id, tempdir, PICKLE_KEY)
        pickle_libolm = store._get_account().account

        if version == "v2":
            # unpickle via libolm
            if not package_installed("olm"):
                pytest.skip("requires olm")
            import olm as libolm

            account = libolm.Account.from_pickle(pickle_libolm, PICKLE_KEY)
            assert isinstance(account, libolm.Account)

        elif version == "v4":
            # unpickle via vodozemac
            account = vodozemac.Account.from_libolm_pickle(
                pickle_libolm.decode(), PICKLE_KEY.encode()
            )
            assert isinstance(account, vodozemac.Account)

        # load account with pickle upgrade
        olm = Olm(user_id, device_id, store)
        assert not olm.account.upgrade_pickle
        assert (
            olm.account.identity_keys["curve25519"]
            == "Xjuu9d2KjHLGIHpCOCHS7hONQahapiwI1MhVmlPlCFM"
        )
        assert (
            olm.account.identity_keys["ed25519"]
            == "FEfrmWlasr4tcMtbNX/BU5lbdjmpt3ptg8ApTD8YAh4"
        )

        # upgraded vodozemac pickle format
        store = DefaultStore(user_id, device_id, tempdir, PICKLE_KEY)
        pickle_vodozemac = store._get_account().account
        assert pickle_vodozemac != pickle_libolm

        account = vodozemac.Account.from_pickle(
            pickle_vodozemac.decode(), derive_pickle_key(PICKLE_KEY)
        )
        assert isinstance(account, vodozemac.Account)

        # load account with no pickle upgrade
        olm = Olm(user_id, device_id, store)
        assert not olm.account.upgrade_pickle
        assert (
            olm.account.identity_keys["curve25519"]
            == "Xjuu9d2KjHLGIHpCOCHS7hONQahapiwI1MhVmlPlCFM"
        )
        assert (
            olm.account.identity_keys["ed25519"]
            == "FEfrmWlasr4tcMtbNX/BU5lbdjmpt3ptg8ApTD8YAh4"
        )

        # unchanged vodozemac pickle format
        store = DefaultStore(user_id, device_id, tempdir, PICKLE_KEY)
        pickle = store._get_account().account
        assert pickle == pickle_vodozemac

    def test_fingerprint_store(self, monkeypatch):
        def mocksave(self):
            return

        monkeypatch.setattr(KeyStore, "_save", mocksave)
        store = KeyStore(str(Path(self.store_path) / "ephemeral_devices"))
        account = OlmAccount()
        device = OlmDevice("example", "DEVICEID", account.identity_keys)
        key = Key.from_olmdevice(device)

        assert key not in store
        assert store.add(key)
        assert key in store
        assert store.remove(key)
        assert store.check(key) is False

    def test_fingerprint_store_loading(self):
        store = KeyStore(str(ENCRYPTION_FIXTURES / "known_devices"))
        key = Ed25519Key(
            "example", "DEVICEID", "2MX1WOCAmE9eyywGdiMsQ4RxL2SIKVeyJXiSjVFycpA"
        )

        assert key in store

    def test_invalid_store_entry_equality(self):
        entry = Ed25519Key(
            "example", "DEVICEID", "2MX1WOCAmE9eyywGdiMsQ4RxL2SIKVeyJXiSjVFycpA"
        )

        assert entry != 1

    def test_differing_store_entries(self):
        alice = Ed25519Key(
            "alice", "DEVICEID", "2MX1WOCAmE9eyywGdiMsQ4RxL2SIKVeyJXiSjVFycpA"
        )

        bob = Ed25519Key(
            "bob", "DEVICEDI", "3MX1WOCAmE9eyywGdiMsQ4RxL2SIKVeyJXiSjVFycpA"
        )

        assert alice != bob

    def _create_session(self):
        alice = OlmAccount()
        bob = OlmAccount()
        bob.generate_one_time_keys(1)
        one_time = list(bob.one_time_keys["curve25519"].values())[0]
        id_key = bob.identity_keys["curve25519"]
        s = OutboundSession(alice, id_key, one_time)
        return alice, bob, s

    def test_session_store(self):
        _alice, bob, s = self._create_session()
        store = SessionStore()
        store.add(bob.identity_keys["curve25519"], s)
        assert s in store

    def test_session_store_sort(self):
        alice, bob, s = self._create_session()
        bob.generate_one_time_keys(1)
        one_time = list(bob.one_time_keys["curve25519"].values())[0]
        curve_key = bob.identity_keys["curve25519"]
        s2 = OutboundSession(alice, curve_key, one_time)

        store = SessionStore()
        store.add(curve_key, s)
        store.add(curve_key, s2)

        if s.use_time > s2.use_time:
            assert s == store.get(curve_key)
        else:
            assert s2 == store.get(curve_key)

    def test_device_store(self):
        alice = OlmDevice(
            "example",
            "DEVICEID",
            {
                "ed25519": "2MX1WOCAmE9eyywGdiMsQ4RxL2SIKVeyJXiSjVFycpA",
                "curve25519": "3MX1WOCAmE9eyywGdiMsQ4RxL2SIKVeyJXiSjVFycpA",
            },
        )

        store = DeviceStore()

        assert store.add(alice)
        assert store.add(alice) is False
        assert alice in store

    def test_olm_outbound_session_create(self):
        bob = OlmAccount()
        bob.generate_one_time_keys(1)
        one_time = list(bob.one_time_keys["curve25519"].values())[0]

        bob_device = OlmDevice(BobId, Bob_device, bob.identity_keys)

        olm = self.ephemeral_olm
        olm.device_store[bob_device.user_id][bob_device.id] = bob_device
        olm.create_session(one_time, bob_device.curve25519)
        assert isinstance(
            olm.session_store.get(bob.identity_keys["curve25519"]), OutboundSession
        )

    def test_olm_session_load(self):
        olm = self._load("example", "DEVICEID", PICKLE_KEY)

        bob_session = olm.session_store.get(
            "+Qs131S/odNdWG6VJ8hiy9YZW0us24wnsDjYQbaxLk4"
        )
        assert bob_session
        assert bob_session.id == "EeEiqT9LjCtECaN7WTqcBQ7D5Dwm4+/L9Uxr1IyPAts"

    def test_olm_session_pickle_upgrade_from_libolm(self, tempdir):
        user_id = "example"
        device_id = "DEVICEID"

        source = ENCRYPTION_FIXTURES / "example_DEVICEID.libolm_account_pickle_v4.db"
        target = Path(tempdir) / default_store_filename(user_id, device_id, "db")
        copyfile(source, target)

        # libolm pickle format
        store = DefaultStore(user_id, device_id, tempdir, PICKLE_KEY)
        pickles_libolm = set()
        with store.database.bind_ctx(store.models):
            # unpickle via vodozemac
            for s in store._get_account().olm_sessions:
                pickles_libolm.add(s.session)
                session = vodozemac.Session.from_libolm_pickle(
                    s.session.decode(), PICKLE_KEY.encode()
                )
                assert isinstance(session, vodozemac.Session)

        # load account with pickle upgrade
        olm = Olm(user_id, device_id, store)
        bob_session = olm.session_store.get(
            "+Qs131S/odNdWG6VJ8hiy9YZW0us24wnsDjYQbaxLk4"
        )
        assert bob_session
        assert bob_session.id == "EeEiqT9LjCtECaN7WTqcBQ7D5Dwm4+/L9Uxr1IyPAts"
        assert not bob_session.upgrade_pickle

        # upgraded vodozemac pickle format
        store = DefaultStore(user_id, device_id, tempdir, PICKLE_KEY)
        pickles_vodozemac = set()
        with store.database.bind_ctx(store.models):
            # unpickle via vodozemac
            for s in store._get_account().olm_sessions:
                pickles_vodozemac.add(s.session)
                session = vodozemac.Session.from_pickle(
                    s.session.decode(), derive_pickle_key(PICKLE_KEY)
                )
                assert isinstance(session, vodozemac.Session)
        assert not pickles_vodozemac.intersection(pickles_libolm)

        # load account with no pickle upgrade
        olm = Olm(user_id, device_id, store)
        bob_session = olm.session_store.get(
            "+Qs131S/odNdWG6VJ8hiy9YZW0us24wnsDjYQbaxLk4"
        )
        assert bob_session
        assert bob_session.id == "EeEiqT9LjCtECaN7WTqcBQ7D5Dwm4+/L9Uxr1IyPAts"
        assert not bob_session.upgrade_pickle

        # unchanged upgraded vodozemac pickle format
        store = DefaultStore(user_id, device_id, tempdir, PICKLE_KEY)
        with store.database.bind_ctx(store.models):
            pickles = {s.session for s in store._get_account().olm_sessions}
        assert pickles == pickles_vodozemac

    def test_inbound_group_session_pickle_upgrade_from_libolm(self, tempdir):
        user_id = "@example:localhost"
        device_id = "DEVICEID"

        sender_key = "N6XtYK/YQ0VD3equiUvrCCvCT5gBENB0+igXcb3KkRk"
        session_id = "u1HJVAIqIhdVQ7RzJLRxfNBAsNlE2sIT34Xe3beabHk"

        source = ENCRYPTION_FIXTURES / "libolm_inbound_group_session_pickle_v1.db"
        target = Path(tempdir) / default_store_filename(user_id, device_id, "db")
        copyfile(source, target)

        # libolm pickle format
        store = DefaultStore(user_id, device_id, tempdir, PICKLE_KEY)
        pickles_libolm = set()
        with store.database.bind_ctx(store.models):
            # unpickle via vodozemac
            for s in store._get_account().inbound_group_sessions:
                pickles_libolm.add(s.session)
                session = vodozemac.InboundGroupSession.from_libolm_pickle(
                    s.session.decode(), PICKLE_KEY.encode()
                )
                assert isinstance(session, vodozemac.InboundGroupSession)

        # load account with pickle upgrade
        olm = Olm(user_id, device_id, store)
        session = olm.inbound_group_store.get("!test_room", sender_key, session_id)
        assert session
        assert session.id == session_id
        assert not session.upgrade_pickle

        # upgraded vodozemac pickle format
        store = DefaultStore(user_id, device_id, tempdir, PICKLE_KEY)
        pickles_vodozemac = set()
        with store.database.bind_ctx(store.models):
            # unpickle via vodozemac
            for s in store._get_account().inbound_group_sessions:
                pickles_vodozemac.add(s.session)
                session = vodozemac.InboundGroupSession.from_pickle(
                    s.session.decode(), derive_pickle_key(PICKLE_KEY)
                )
                assert isinstance(session, vodozemac.InboundGroupSession)
        assert not pickles_vodozemac.intersection(pickles_libolm)

        # load account with no pickle upgrade
        olm = Olm(user_id, device_id, store)
        session = olm.inbound_group_store.get("!test_room", sender_key, session_id)
        assert session
        assert session.id == session_id
        assert not session.upgrade_pickle

        # unchanged upgraded vodozemac pickle format
        store = DefaultStore(user_id, device_id, tempdir, PICKLE_KEY)
        with store.database.bind_ctx(store.models):
            pickles = {s.session for s in store._get_account().inbound_group_sessions}
        assert pickles == pickles_vodozemac

    def test_olm_group_session_store(self):
        olm = self.ephemeral_olm
        bob_account = OlmAccount()
        outbound_session = OutboundGroupSession()
        olm.create_group_session(
            bob_account.identity_keys["curve25519"],
            bob_account.identity_keys["ed25519"],
            "!test_room",
            outbound_session.id,
            outbound_session.session_key,
        )

        del olm

        olm = self.ephemeral_olm

        bob_session = olm.inbound_group_store.get(
            "!test_room", bob_account.identity_keys["curve25519"], outbound_session.id
        )

        assert bob_session
        assert bob_session.id == outbound_session.id

    def test_keys_query(self):
        olm = self.ephemeral_olm
        parsed_dict = TestClass._load_response("tests/data/keys_query.json")
        response = KeysQueryResponse.from_dict(parsed_dict)

        assert isinstance(response, KeysQueryResponse)

        olm.handle_response(response)
        device = olm.device_store["@alice:example.org"]["JLAFKJWSCS"]
        assert device.ed25519 == "nE6W2fCblxDcOFmeEtCHNl8/l8bXcu7GKyAswA4r3mM"

        del olm

        olm = self.ephemeral_olm
        device = olm.device_store["@alice:example.org"]["JLAFKJWSCS"]
        assert device.ed25519 == "nE6W2fCblxDcOFmeEtCHNl8/l8bXcu7GKyAswA4r3mM"

    def test_same_query_response_twice(self, monkeypatch):
        olm = self.ephemeral_olm
        parsed_dict = TestClass._load_response("tests/data/keys_query.json")
        response = KeysQueryResponse.from_dict(parsed_dict)
        olm.handle_response(response)
        assert response.changed

        saves = []
        with monkeypatch.context() as patch:
            patch.setattr(olm.store, "save_device_keys", saves.append)
            olm.handle_response(response)
        assert not response.changed
        assert not saves

        deletion = KeysQueryResponse(device_keys={AliceId: {}}, failures={})
        olm.handle_response(deletion)
        assert deletion.changed[AliceId]["JLAFKJWSCS"].deleted
        assert olm.store.load_device_keys()[AliceId]["JLAFKJWSCS"].deleted

    def _memory_olm(self, user_id, device_id):
        return Olm(user_id, device_id, SqliteMemoryStore(user_id, device_id))

    def test_replace_rotated_device_keys(self):
        alice = self._memory_olm(AliceId, Alice_device)

        def bob_query_response():
            # A fresh in-memory machine generates a new identity for the
            # same user id/device id pair, like a client that kept its
            # access token but lost its crypto store.
            bob = self._memory_olm(BobId, Bob_device)
            payload = bob.share_keys()["device_keys"]
            return KeysQueryResponse.from_dict(
                {"device_keys": {BobId: {Bob_device: payload}}, "failures": {}}
            )

        alice.handle_response(bob_query_response())
        device = alice.device_store[BobId][Bob_device]
        old_ed25519 = device.ed25519
        alice.store.verify_device(device)

        # A rotated identity is ignored by default.
        rotated = bob_query_response()
        alice.handle_response(rotated)
        device = alice.device_store[BobId][Bob_device]
        assert device.ed25519 == old_ed25519
        assert device.verified

        # With the opt-in policy the new identity replaces the stale one,
        # the trust earned by the old identity is dropped, and a device
        # that had been marked deleted comes back to life.
        alice.replace_rotated_device_keys = True
        device.deleted = True
        alice.handle_response(rotated)
        device = alice.device_store[BobId][Bob_device]
        new_keys = rotated.device_keys[BobId][Bob_device]["keys"]
        assert device.ed25519 == new_keys[f"ed25519:{Bob_device}"]
        assert device.curve25519 == new_keys[f"curve25519:{Bob_device}"]
        assert not device.deleted
        assert device.trust_state == TrustState.unset
        assert Bob_device in rotated.changed[BobId]

        # The replacement and the trust reset must survive a restart: a new
        # machine on the same store must not resurrect the old identity or
        # the verified state (sqlite stores key trust by device row, not by
        # key material).
        restarted = Olm(AliceId, Alice_device, alice.store)
        device = restarted.device_store[BobId][Bob_device]
        assert device.ed25519 == new_keys[f"ed25519:{Bob_device}"]
        assert device.trust_state == TrustState.unset

        # A blacklisted device stays blacklisted across a rotation, in
        # memory and across a restart.
        device = alice.device_store[BobId][Bob_device]
        alice.store.blacklist_device(device)
        alice.handle_response(bob_query_response())
        device = alice.device_store[BobId][Bob_device]
        assert device.trust_state == TrustState.blacklisted
        restarted = Olm(AliceId, Alice_device, alice.store)
        device = restarted.device_store[BobId][Bob_device]
        assert device.trust_state == TrustState.blacklisted

    @pytest.mark.parametrize("outcome", ("commit", "rollback"))
    def test_adopted_rotation_updates_keys_and_trust_atomically(
        self,
        monkeypatch,
        outcome,
    ):
        database_name = "journal.db"
        source_store = DefaultStore(
            AliceId,
            Alice_device,
            self.store_path,
            PICKLE_KEY,
            database_name=database_name,
        )
        source_olm = Olm(AliceId, Alice_device, source_store)

        def bob_query_response():
            bob = self._memory_olm(BobId, Bob_device)
            payload = bob.share_keys()["device_keys"]
            return KeysQueryResponse.from_dict(
                {"device_keys": {BobId: {Bob_device: payload}}, "failures": {}}
            )

        source_olm.handle_response(bob_query_response())
        old_device = source_olm.device_store[BobId][Bob_device]
        source_store.verify_device(old_device)
        source_store.database.close()
        del source_olm

        sidecar_paths = tuple(
            Path(self.store_path)
            / default_store_filename(AliceId, Alice_device, suffix)
            for suffix in (
                "trusted_devices",
                "blacklisted_devices",
                "ignored_devices",
            )
        )
        sidecars_before = tuple(
            path.read_bytes() if path.exists() else None for path in sidecar_paths
        )
        owner = DurableStore(
            Path(self.store_path),
            source_store_class=DefaultStore,
            user_id=AliceId,
            device_id=Alice_device,
            consumer_id=UUID("22222222-2222-4222-8222-222222222222"),
            pickle_key=PICKLE_KEY,
            database_name=database_name,
        )
        try:
            store = owner.matrix
            alice = Olm(
                AliceId,
                Alice_device,
                store,
                replace_rotated_device_keys=True,
            )

            def snapshot():
                with owner.transaction():
                    return tuple(
                        tuple(row)
                        for row in store.database.execute_sql(
                            "SELECT d.deleted, d.display_name, k.key_type, k.key, "
                            "t.state FROM devicekeys AS d "
                            "JOIN keys AS k ON k.device_id = d.id "
                            "LEFT JOIN devicetruststate AS t ON t.device_id = d.id "
                            "WHERE d.user_id = ? AND d.device_id = ? "
                            "ORDER BY k.key_type",
                            (BobId, Bob_device),
                        ).fetchall()
                    )

            before = snapshot()
            assert {row[4] for row in before} == {TrustState.verified.value}
            rotated = bob_query_response()
            new_keys = rotated.device_keys[BobId][Bob_device]["keys"]

            def forbidden_sidecar_write(_store):
                raise AssertionError("durable rotation wrote a legacy trust sidecar")

            monkeypatch.setattr(KeyStore, "_save", forbidden_sidecar_write)

            class InjectedFailure(Exception):
                pass

            if outcome == "rollback":
                save_device_keys = store.save_device_keys

                def fail_after_key_write(device_keys):
                    save_device_keys(device_keys)
                    raise InjectedFailure

                monkeypatch.setattr(store, "save_device_keys", fail_after_key_write)

            if outcome == "rollback":
                with pytest.raises(InjectedFailure):
                    with owner.transaction():
                        alice.handle_response(rotated)
                assert snapshot() == before
            else:
                with owner.transaction():
                    alice.handle_response(rotated)
                after = snapshot()
                assert after != before
                assert {row[4] for row in after} == {TrustState.unset.value}
                assert {row[3] for row in after} == {
                    new_keys[f"curve25519:{Bob_device}"],
                    new_keys[f"ed25519:{Bob_device}"],
                }

            assert (
                tuple(
                    path.read_bytes() if path.exists() else None
                    for path in sidecar_paths
                )
                == sidecars_before
            )
        finally:
            owner.close()

    def test_olm_inbound_session(self, monkeypatch):
        def mocksave(self):
            return

        monkeypatch.setattr(KeyStore, "_save", mocksave)

        # create three new accounts
        alice = self._load(AliceId, Alice_device)
        bob = self._load(BobId, Bob_device)
        malory = self._load(BobId, Bob_device)

        # create olm devices for each others known devices list
        alice_device = OlmDevice(AliceId, Alice_device, alice.account.identity_keys)
        bob_device = OlmDevice(BobId, Bob_device, bob.account.identity_keys)

        malory_device = OlmDevice(MaloryId, Malory_device, malory.account.identity_keys)

        # add the devices to the device list
        alice.device_store.add(bob_device)
        alice.device_store.add(malory_device)
        bob.device_store.add(alice_device)

        # bob creates one time keys
        bob.account.generate_one_time_keys(1)
        one_time = list(bob.account.one_time_keys["curve25519"].values())[0]
        # Mark the keys as published
        bob.account.mark_keys_as_published()

        # alice creates an outbound olm session with bob
        alice.create_session(one_time, bob_device.curve25519)

        # alice creates an group session
        alice.create_outbound_group_session("!test:example.org")
        group_session = alice.outbound_group_sessions["!test:example.org"]

        # alice shares the group session with bob, but bob isn't verified
        with pytest.raises(OlmTrustError):
            _sharing_with, to_device = alice.share_group_session(
                "!test:example.org", [BobId]
            )

        alice.verify_device(bob_device)

        # alice shares the group session with bob and malory, but malory isn't
        # blocked
        with pytest.raises(OlmTrustError):
            _sharing_with, to_device = alice.share_group_session(
                "!test:example.org", [BobId, MaloryId]
            )

        alice.blacklist_device(malory_device)
        _sharing_with, to_device = alice.share_group_session(
            "!test:example.org", [BobId, MaloryId]
        )

        # check that we aren't sharing the group session with malory
        with pytest.raises(KeyError):
            to_device["messages"][MaloryId][malory_device.id]["ciphertext"]

        ciphertext = to_device["messages"][BobId][bob_device.id]["ciphertext"]

        olm_event_dict = {
            "sender": AliceId,
            "type": "m.room.encrypted",
            "content": {
                "algorithm": Olm._olm_algorithm,
                "sender_key": alice_device.curve25519,
                "ciphertext": ciphertext,
            },
        }

        olm_event = OlmEvent.from_dict(olm_event_dict)

        assert isinstance(olm_event, OlmEvent)

        # bob decrypts the message and creates a new inbound session with alice
        # pdb.set_trace()
        bob.decrypt_event(olm_event)

        # we check that the session is there
        assert bob.session_store.get(alice_device.curve25519)
        # we check that the group session is there
        assert bob.inbound_group_store.get(
            "!test:example.org",
            alice_device.curve25519,
            group_session.id,
        )

        # Test another round of sharing, this time with an existing session
        alice.create_outbound_group_session(TEST_ROOM)
        group_session = alice.outbound_group_sessions[TEST_ROOM]

        _sharing_with, to_device = alice.share_group_session(
            TEST_ROOM, [BobId, MaloryId]
        )

        ciphertext = to_device["messages"][BobId][bob_device.id]["ciphertext"]

        olm_event_dict = {
            "sender": AliceId,
            "type": "m.room.encrypted",
            "content": {
                "algorithm": Olm._olm_algorithm,
                "sender_key": alice_device.curve25519,
                "ciphertext": ciphertext,
            },
        }

        olm_event = OlmEvent.from_dict(olm_event_dict)
        assert isinstance(olm_event, OlmEvent)

        event = bob.decrypt_event(olm_event)
        assert event

        assert bob.inbound_group_store.get(
            TEST_ROOM,
            alice_device.curve25519,
            group_session.id,
        )

    def test_group_session_sharing(self, monkeypatch):
        def mocksave(self):
            return

        monkeypatch.setattr(KeyStore, "_save", mocksave)

        # create three new accounts
        alice = self._load(AliceId, Alice_device)
        bob = self._load(BobId, Bob_device)
        malory = self._load(BobId, Bob_device)

        # create olm devices for each others known devices list
        alice_device = OlmDevice(AliceId, Alice_device, alice.account.identity_keys)
        bob_device = OlmDevice(BobId, Bob_device, bob.account.identity_keys)

        malory_device = OlmDevice(MaloryId, Malory_device, malory.account.identity_keys)

        # add the devices to the device list
        alice.device_store.add(bob_device)
        alice.device_store.add(malory_device)
        bob.device_store.add(alice_device)

        # bob creates one time keys
        bob.account.generate_one_time_keys(1)
        one_time = list(bob.account.one_time_keys["curve25519"].values())[0]
        # Mark the keys as published
        bob.account.mark_keys_as_published()

        # alice creates an outbound olm session with bob
        alice.create_session(one_time, bob_device.curve25519)

        alice.verify_device(bob_device)
        alice.verify_device(malory_device)

        alice._maxToDeviceMessagesPerRequest = 1

        sharing_with, _to_device = alice.share_group_session(
            "!test:example.org", [BobId, MaloryId]
        )
        group_session = alice.outbound_group_sessions["!test:example.org"]

        assert group_session

        assert len(sharing_with) == 1
        assert not group_session.users_shared_with

        group_session.users_shared_with.update(sharing_with)

        sharing_with, _to_device = alice.share_group_session(
            "!test:example.org", [BobId, MaloryId]
        )

        assert len(sharing_with) == 1

    def test_room_key_event(self):
        olm = self.ephemeral_olm

        session = OutboundGroupSession()

        payload = {
            "sender": BobId,
            "sender_device": Bob_device,
            "type": "m.room_key",
            "content": {
                "algorithm": "m.megolm.v1.aes-sha2",
                "room_id": TEST_ROOM,
                "session_id": session.id,
                "session_key": session.session_key,
            },
            "keys": {},
        }

        bad_event = olm._handle_room_key_event(
            BobId, "Xjuu9d2KjHLGIHpCOCHS7hONQahapiwI1MhVmlPlCFM", {}
        )

        assert isinstance(bad_event, UnknownBadEvent)

        event = olm._handle_room_key_event(
            BobId, "Xjuu9d2KjHLGIHpCOCHS7hONQahapiwI1MhVmlPlCFM", payload
        )

        assert not event

        payload["keys"] = {"ed25519": "FEfrmWlasr4tcMtbNX/BU5lbdjmpt3ptg8ApTD8YAh4"}

        event = olm._handle_room_key_event(
            BobId, "Xjuu9d2KjHLGIHpCOCHS7hONQahapiwI1MhVmlPlCFM", payload
        )

        assert isinstance(event, RoomKeyEvent)

    def test_forwarded_room_key_event(self, alice_account_pair):
        olm, bob = alice_account_pair

        device = olm.device_store[bob.user_id][bob.device_id]

        session = OutboundGroupSession()
        session = InboundGroupSession(
            session.session_key,
            device.ed25519,
            device.curve25519,
            TEST_ROOM,
        )

        payload = {
            "sender": device.user_id,
            "sender_device": device.device_id,
            "type": "m.forwarded_room_key",
            "content": {
                "algorithm": "m.megolm.v1.aes-sha2",
                "room_id": session.room_id,
                "session_id": session.id,
                "session_key": session.export_session(session.first_known_index),
                "sender_key": session.sender_key,
                "sender_claimed_ed25519_key": session.ed25519,
                "forwarding_curve25519_key_chain": session.forwarding_chain,
            },
            "keys": {"ed25519": session.ed25519},
        }

        bad_event = olm._handle_room_key_event(device.user_id, device.curve25519, {})
        assert isinstance(bad_event, UnknownBadEvent)

        event = olm._handle_forwarded_room_key_event(
            device.user_id, device.curve25519, payload
        )
        assert not event

        key_request = OutgoingKeyRequest(
            session.id,
            session.id,
            session.room_id,
            "m.megolm.v1.aes-sha2",
        )

        olm.outgoing_key_requests[session.id] = key_request
        event = olm._handle_olm_event(device.user_id, device.curve25519, payload)
        assert isinstance(event, ForwardedRoomKeyEvent)

    def test_unknown_olm_event_passthrough(self, alice_account_pair):
        olm, bob = alice_account_pair

        device = olm.device_store[bob.user_id][bob.device_id]

        payload = {
            "sender": device.user_id,
            "sender_device": device.device_id,
            "type": "io.element.call.encryption_keys",
            "content": {
                "keys": {"index": 0, "key": "AAAAAAAAAAAAAAAAAAAAAA=="},
                "room_id": TEST_ROOM,
            },
            "keys": {"ed25519": device.ed25519},
        }

        event = olm._handle_olm_event(device.user_id, device.curve25519, payload)
        assert isinstance(event, UnknownToDeviceEvent)
        assert event.sender == device.user_id
        assert event.type == "io.element.call.encryption_keys"
        assert event.source["content"]["keys"]["index"] == 0

    @pytest.mark.parametrize("value", ["\ud800", float("nan")])
    def test_olm_decryption_rejects_payload_that_is_not_strict_json(
        self, olm_account, bob_account, value
    ):
        alice = olm_account
        bob = bob_account
        bob_device = OlmDevice(bob.user_id, bob.device_id, bob.account.identity_keys)
        alice.device_store.add(bob_device)
        bob.device_store.add(
            OlmDevice(alice.user_id, alice.device_id, alice.account.identity_keys)
        )
        bob.account.generate_one_time_keys(1)
        one_time = list(bob.account.one_time_keys["curve25519"].values())[0]
        bob.account.mark_keys_as_published()
        alice.create_session(one_time, bob_device.curve25519)
        session = alice.session_store.get(bob_device.curve25519)

        olm_content = alice._olm_encrypt(
            session, bob_device, "m.dummy", {"value": value}
        )
        event = ToDeviceEvent.parse_event(
            {
                "sender": alice.user_id,
                "type": "m.room.encrypted",
                "content": olm_content,
            }
        )

        assert isinstance(event, OlmEvent)
        assert bob.decrypt_event(event) is None

    def test_user_verification_status(self, monkeypatch):
        def mocksave(self):
            return

        monkeypatch.setattr(KeyStore, "_save", mocksave)

        # create three new accounts
        alice = self._load(AliceId, Alice_device)
        bob = self._load(BobId, Bob_device)

        # create olm devices for each others known devices list
        bob_device = OlmDevice(BobId, Bob_device, bob.account.identity_keys)

        bob2_device = OlmDevice(BobId, Malory_device, bob.account.identity_keys)

        alice.device_store.add(bob_device)

        assert not alice.user_fully_verified(BobId)

        alice.verify_device(bob_device)
        assert alice.user_fully_verified(BobId)

        alice.device_store.add(bob2_device)
        assert not alice.user_fully_verified(BobId)

        alice.verify_device(bob2_device)
        assert alice.user_fully_verified(BobId)

    def test_group_decryption(self):
        olm = self.ephemeral_olm
        olm.create_outbound_group_session(TEST_ROOM)

        message = {
            "type": "m.room.message",
            "content": {
                "msgtype": "m.text",
                "body": "hello wordl",
            },
        }

        with pytest.raises(GroupEncryptionError):
            encrypted_dict = olm.group_encrypt(TEST_ROOM, message)

        session = olm.outbound_group_sessions[TEST_ROOM]
        session.shared = True

        encrypted_dict = olm.group_encrypt(TEST_ROOM, message)

        megolm = {"type": "m.room.encrypted", "content": encrypted_dict}

        megolm_event = MegolmEvent.from_dict(megolm)
        assert isinstance(megolm_event, UnknownBadEvent)

        megolm["event_id"] = "1"
        megolm["sender"] = "@ephemeral:example.org"
        megolm["origin_server_ts"] = 0

        megolm_event = MegolmEvent.from_dict(megolm)

        assert isinstance(megolm_event, MegolmEvent)

        with pytest.raises(EncryptionError):
            event = olm.decrypt_megolm_event(megolm_event)

        session_store = olm.inbound_group_store
        olm.inbound_group_store = GroupSessionStore()

        with pytest.raises(EncryptionError):
            event = olm.decrypt_megolm_event(megolm_event)

        olm.inbound_group_store = session_store

        megolm_event.room_id = TEST_ROOM
        event = olm.decrypt_event(megolm_event)
        assert isinstance(event, RoomMessageText)
        assert event.decrypted

    def test_group_encrypt_uncounted_decrypts(self):
        olm = self.ephemeral_olm
        olm.create_outbound_group_session(TEST_ROOM)
        session = olm.outbound_group_sessions[TEST_ROOM]
        session.shared = True
        content = {"v": 1, "reply": "$reply", "seq": 0}

        encrypted_dict = olm.group_encrypt(
            TEST_ROOM, {"type": "io.mindroom.live", "content": content}, count=False
        )

        assert session.message_count == 0
        inbound = olm.inbound_group_store.get(
            TEST_ROOM, encrypted_dict["sender_key"], encrypted_dict["session_id"]
        )
        assert inbound is not None
        plaintext, message_index = inbound.decrypt(encrypted_dict["ciphertext"])
        assert message_index == 0
        assert json.loads(plaintext) == {
            "type": "io.mindroom.live",
            "content": content,
            "room_id": TEST_ROOM,
        }

    @pytest.mark.parametrize(
        "content",
        [
            {"msgtype": "m.text", "body": "hi \ud800"},
            {"msgtype": "m.text", "body": "hi", "count": float("nan")},
        ],
    )
    def test_group_decryption_rejects_payload_that_is_not_strict_json(self, content):
        olm = self.ephemeral_olm
        olm.create_outbound_group_session(TEST_ROOM)
        olm.outbound_group_sessions[TEST_ROOM].shared = True
        encrypted_dict = olm.group_encrypt(
            TEST_ROOM, {"type": "m.room.message", "content": content}
        )
        megolm_event = MegolmEvent.from_dict(
            {
                "type": "m.room.encrypted",
                "event_id": "1",
                "sender": "@ephemeral:example.org",
                "origin_server_ts": 0,
                "room_id": TEST_ROOM,
                "content": encrypted_dict,
            }
        )

        with pytest.raises(EncryptionError, match="Error parsing payload"):
            olm.decrypt_megolm_event(megolm_event)
        assert olm.decrypt_event(megolm_event) is None

    def _megolm_event_with_nested_list(self, olm, depth):
        """Encrypt a message whose content holds a list nested depth levels deep."""
        olm.create_outbound_group_session(TEST_ROOM)
        session = olm.outbound_group_sessions[TEST_ROOM]
        plaintext = (
            '{"type":"m.room.message","room_id":"' + TEST_ROOM + '",'
            '"content":{"msgtype":"m.text","body":"hi","nested":'
            + "[" * depth
            + "]" * depth
            + "}}"
        )
        return MegolmEvent.from_dict(
            {
                "type": "m.room.encrypted",
                "event_id": "1",
                "sender": "@ephemeral:example.org",
                "origin_server_ts": 0,
                "room_id": TEST_ROOM,
                "content": {
                    "algorithm": "m.megolm.v1.aes-sha2",
                    "sender_key": olm.account.identity_keys["curve25519"],
                    "ciphertext": session._session.encrypt(
                        plaintext.encode()
                    ).to_base64(),
                    "session_id": session.id,
                    "device_id": olm.device_id,
                },
            }
        )

    # The payload object and its content add two levels to the nested list.
    @pytest.mark.parametrize("depth", [127, 100_000])
    def test_group_decryption_rejects_payload_nested_too_deeply(self, depth):
        olm = self.ephemeral_olm
        megolm_event = self._megolm_event_with_nested_list(olm, depth)

        with pytest.raises(EncryptionError, match="nested too deeply"):
            olm.decrypt_megolm_event(megolm_event)

    def test_group_decryption_payload_at_the_nesting_cap_is_stored(self):
        olm = self.ephemeral_olm
        megolm_event = self._megolm_event_with_nested_list(olm, 126)

        event = olm.decrypt_event(megolm_event)

        assert isinstance(event, RoomMessageText)
        record = freeze_event(_SyncItem("event", event))
        assert decode_records(encode_records((record,)))[0].source == event.source

    def test_group_decryption_replaces_invalid_utf8(self):
        olm = self.ephemeral_olm
        olm.create_outbound_group_session(TEST_ROOM)
        session = olm.outbound_group_sessions[TEST_ROOM]
        plaintext = (
            b'{"type":"m.room.message","room_id":"' + TEST_ROOM.encode() + b'",'
            b'"content":{"msgtype":"m.text","body":"hi \xff"}}'
        )
        megolm_event = MegolmEvent.from_dict(
            {
                "type": "m.room.encrypted",
                "event_id": "1",
                "sender": "@ephemeral:example.org",
                "origin_server_ts": 0,
                "room_id": TEST_ROOM,
                "content": {
                    "algorithm": "m.megolm.v1.aes-sha2",
                    "sender_key": olm.account.identity_keys["curve25519"],
                    "ciphertext": session._session.encrypt(plaintext).to_base64(),
                    "session_id": session.id,
                    "device_id": olm.device_id,
                },
            }
        )

        event = olm.decrypt_event(megolm_event)

        assert isinstance(event, RoomMessageText)
        assert event.body == "hi \ufffd"

    def _megolm_event_with_plaintext(self, olm, plaintext, **wire):
        """Encrypt any JSON value as the Megolm payload of a room event."""
        olm.create_outbound_group_session(TEST_ROOM)
        session = olm.outbound_group_sessions[TEST_ROOM]
        return MegolmEvent.from_dict(
            {
                "type": "m.room.encrypted",
                "event_id": "$cipher",
                "sender": "@ephemeral:example.org",
                "origin_server_ts": 0,
                "room_id": TEST_ROOM,
                "content": {
                    "algorithm": "m.megolm.v1.aes-sha2",
                    "sender_key": olm.account.identity_keys["curve25519"],
                    "ciphertext": session._session.encrypt(
                        json.dumps(plaintext).encode()
                    ).to_base64(),
                    "session_id": session.id,
                    "device_id": olm.device_id,
                },
                **wire,
            }
        )

    @pytest.mark.parametrize(
        ("plaintext", "parsed"),
        [
            ({"type": "m.room.message", "unsigned": 5}, RoomMessageText),
            ({"type": "m.room.message", "unsigned": []}, RoomMessageText),
            ({"type": "m.room.message", "unsigned": "s"}, RoomMessageText),
            (
                {"type": "m.room.message", "unsigned": {"transaction_id": "forged"}},
                RoomMessageText,
            ),
            (
                {
                    "type": "m.room.message",
                    "unsigned": {
                        "redacted_because": {
                            "sender": "@ephemeral:example.org",
                            "content": {},
                        }
                    },
                },
                RoomMessageText,
            ),
            (
                {
                    "type": "m.room.member",
                    "state_key": "@ephemeral:example.org",
                    "content": {"membership": "join"},
                    "unsigned": {"prev_content": 5},
                },
                RoomMemberEvent,
            ),
        ],
        ids=[
            "int",
            "list",
            "string",
            "transaction-id",
            "redacted-because",
            "prev-content",
        ],
    )
    def test_group_decryption_ignores_unsigned_from_the_sender(self, plaintext, parsed):
        """The homeserver adds unsigned data, so a copy in the ciphertext is ignored."""
        olm = self.ephemeral_olm
        payload = {
            "room_id": TEST_ROOM,
            "content": {"msgtype": "m.text", "body": "hi"},
            **plaintext,
        }
        megolm_event = self._megolm_event_with_plaintext(olm, payload)

        event = olm.decrypt_megolm_event(megolm_event)

        assert type(event) is parsed
        assert event.decrypted
        assert "unsigned" not in event.source
        assert event.transaction_id is None

    def test_group_decryption_keeps_the_servers_transaction_id(self):
        olm = self.ephemeral_olm
        payload = {
            "type": "m.room.message",
            "room_id": TEST_ROOM,
            "content": {"msgtype": "m.text", "body": "hi"},
            "unsigned": 5,
        }
        megolm_event = self._megolm_event_with_plaintext(
            olm, payload, unsigned={"transaction_id": "txn"}
        )

        event = olm.decrypt_megolm_event(megolm_event)

        assert isinstance(event, RoomMessageText)
        assert event.transaction_id == "txn"
        assert event.source["unsigned"] == {"transaction_id": "txn"}

    @pytest.mark.parametrize("plaintext", [5, [], "s", None])
    def test_group_decryption_rejects_payload_that_is_not_an_object(self, plaintext):
        olm = self.ephemeral_olm
        megolm_event = self._megolm_event_with_plaintext(olm, plaintext)

        with pytest.raises(EncryptionError, match="Error parsing payload"):
            olm.decrypt_megolm_event(megolm_event)
        assert olm.decrypt_event(megolm_event) is None

    @pytest.mark.parametrize(
        "plaintext",
        [
            {
                "type": "m.room.message",
                "event_id": "$forged",
                "sender": "@forged:example.org",
                "origin_server_ts": "1",
            },
            {
                "type": "m.room.message",
                "event_id": ["$forged"],
                "sender": ["@forged:example.org"],
                "origin_server_ts": 1,
            },
            {"content": {"msgtype": "m.text", "body": "hi"}},
        ],
        ids=["string-timestamp", "list-envelope", "no-type"],
    )
    def test_undecodable_group_payload_settles_as_a_bad_event(self, plaintext):
        """Only the wire event supplies the event ID, sender and timestamp."""
        olm = self.ephemeral_olm
        megolm_event = self._megolm_event_with_plaintext(
            olm, {"room_id": TEST_ROOM, **plaintext}
        )

        event = olm.decrypt_megolm_event(megolm_event)

        assert isinstance(event, UnknownBadEvent)
        assert not {"event_id", "sender", "origin_server_ts"} & event.source.keys()
        record = freeze_event(_SyncItem("event", event, source=megolm_event.source))
        restored = restore_event(decode_records(encode_records((record,)))[0])
        assert isinstance(restored, UnknownBadEvent)

    def test_key_sharing(self):
        olm = self.ephemeral_olm

        assert olm.should_upload_keys
        to_share = olm.share_keys()

        assert "device_keys" in to_share
        assert "one_time_keys" in to_share
        assert len(to_share["one_time_keys"]) == olm.account.max_one_time_keys

        response = KeysUploadResponse.from_dict(
            {
                "one_time_key_counts": {
                    "curve25519": 0,
                    "signed_curve25519": olm.account.max_one_time_keys,
                }
            }
        )

        olm.handle_response(response)

        assert not olm.should_upload_keys

        with pytest.raises(
            ValueError, match="Can't share any keys, too many keys already shared"
        ):
            olm.share_keys()

        olm.uploaded_key_count -= 1

        assert olm.should_upload_keys
        to_share = olm.share_keys()

        assert "device_keys" not in to_share
        assert "one_time_keys" in to_share
        assert len(to_share["one_time_keys"]) == 1

    def test_outbound_session_creation(self, monkeypatch):
        def mocksave(self):
            return

        monkeypatch.setattr(KeyStore, "_save", mocksave)

        alice = self._load(AliceId, Alice_device)
        bob = self._load(BobId, Bob_device)

        bob_device = OlmDevice(BobId, Bob_device, bob.account.identity_keys)

        assert not alice.get_missing_sessions([BobId])

        alice.device_store.add(bob_device)

        missing = alice.get_missing_sessions([BobId])
        assert not alice.session_store.get(bob_device.curve25519)

        assert BobId in missing
        assert Bob_device in missing[BobId]

        to_share = bob.share_keys()

        one_time_key = list(to_share["one_time_keys"].items())[0]

        key_claim_dict = {
            "one_time_keys": {
                BobId: {
                    Bob_device: {one_time_key[0]: one_time_key[1]},
                },
            },
            "failures": {},
        }

        response = KeysClaimResponse.from_dict(key_claim_dict, TEST_ROOM)

        assert isinstance(response, KeysClaimResponse)

        print(response)

        alice.handle_response(response)

        assert not alice.get_missing_sessions([BobId])
        assert alice.session_store.get(bob_device.curve25519)

    def test_group_session_sharing_new(self, olm_account, bob_account):
        alice = olm_account
        bob = bob_account

        alice_device = OlmDevice(
            alice.user_id, alice.device_id, alice.account.identity_keys
        )
        bob_device = OlmDevice(bob.user_id, bob.device_id, bob.account.identity_keys)

        alice.device_store.add(bob_device)
        bob.device_store.add(alice_device)

        bob.account.generate_one_time_keys(1)
        one_time = list(bob.account.one_time_keys["curve25519"].values())[0]
        bob.account.mark_keys_as_published()

        alice.create_session(one_time, bob_device.curve25519)

        sharing_with, _to_device = alice.share_group_session(
            "!test:example.org", [bob.user_id], ignore_unverified_devices=True
        )

        assert len(sharing_with) == 1
        assert alice.outbound_group_sessions["!test:example.org"]
        assert alice.is_device_ignored(bob_device)

    def test_inbound_session_persists_consumed_one_time_key(self, tempdir):
        alice = Olm(AliceId, Alice_device, DefaultStore(AliceId, Alice_device, tempdir))
        bob = Olm(BobId, Bob_device, DefaultStore(BobId, Bob_device, tempdir))

        alice_device = OlmDevice(
            alice.user_id, alice.device_id, alice.account.identity_keys
        )
        bob_device = OlmDevice(bob.user_id, bob.device_id, bob.account.identity_keys)

        alice.device_store.add(bob_device)
        bob.device_store.add(alice_device)

        bob.account.generate_one_time_keys(1)
        one_time = list(bob.account.one_time_keys["curve25519"].values())[0]
        bob.account.mark_keys_as_published()
        bob.save_account()

        alice.create_session(one_time, bob_device.curve25519)
        _, to_device = alice.share_group_session(
            TEST_ROOM, [bob.user_id], ignore_unverified_devices=True
        )

        olm_message = self.olm_message_to_event(to_device, bob, alice)
        event = ToDeviceEvent.parse_event(olm_message)
        assert isinstance(event, OlmEvent)

        assert bob.decrypt_event(event)

        reloaded_account = DefaultStore(BobId, Bob_device, tempdir).load_account()
        assert reloaded_account

        own_ciphertext = event.ciphertext[bob_device.curve25519]
        message = vodozemac.PreKeyMessage.from_base64(own_ciphertext["body"])

        with pytest.raises(vodozemac.SessionCreationException):
            reloaded_account.create_inbound_session(event.sender_key, message)

    def test_unknown_one_time_key_does_not_escape_decrypt_event(self, tempdir):
        alice = Olm(AliceId, Alice_device, DefaultStore(AliceId, Alice_device, tempdir))
        bob = Olm(BobId, Bob_device, DefaultStore(BobId, Bob_device, tempdir))

        alice_device = OlmDevice(
            alice.user_id, alice.device_id, alice.account.identity_keys
        )
        bob_device = OlmDevice(bob.user_id, bob.device_id, bob.account.identity_keys)

        alice.device_store.add(bob_device)
        bob.device_store.add(alice_device)

        bob.account.generate_one_time_keys(1)
        one_time = list(bob.account.one_time_keys["curve25519"].values())[0]
        bob.account.mark_keys_as_published()
        bob.save_account()

        alice.create_session(one_time, bob_device.curve25519)
        _, to_device = alice.share_group_session(
            TEST_ROOM, [bob.user_id], ignore_unverified_devices=True
        )

        olm_message = self.olm_message_to_event(to_device, bob, alice)
        event = ToDeviceEvent.parse_event(olm_message)
        assert isinstance(event, OlmEvent)

        assert bob.decrypt_event(event)
        bob.session_store = SessionStore()

        assert bob.decrypt_event(event) is None
        assert bob.wedged_devices == [alice_device]

    def test_pending_room_key_requests(self, alice_account_pair, bob_account):
        """Queue one request per recipient device and missing session."""
        first, second = alice_account_pair
        for sender in alice_account_pair:
            device = OlmDevice(
                sender.user_id, sender.device_id, sender.account.identity_keys
            )
            bob_account.device_store.add(device)
            sender.account.generate_one_time_keys(1)
            keys = sender.account.one_time_keys["curve25519"]
            one_time_key = next(iter(keys.values()))
            bob_account.create_session(one_time_key, device.curve25519)

        event = self._megolm_event_with_plaintext(first, {}, sender=first.user_id)
        next_event = MegolmEvent.from_dict({**event.source, "event_id": "$next"})
        other_device = copy.copy(event)
        other_device.device_id = second.device_id
        other_session = copy.copy(event)
        other_session.session_id = "another-session"
        for observed in (event, next_event, other_device, other_session):
            bob_account.check_if_wedged(observed)

        requests = bob_account.outgoing_to_device_messages
        assert [(req.recipient_device, req.session_id) for req in requests] == [
            (first.device_id, event.session_id),
            (second.device_id, event.session_id),
            (first.device_id, other_session.session_id),
        ]

    def test_session_unwedging(self, olm_account, bob_account):
        alice = olm_account
        bob = bob_account

        alice_device = OlmDevice(
            alice.user_id, alice.device_id, alice.account.identity_keys
        )
        bob_device = OlmDevice(bob.user_id, bob.device_id, bob.account.identity_keys)

        alice.device_store.add(bob_device)
        bob.device_store.add(alice_device)

        bob.account.generate_one_time_keys(1)
        one_time = list(bob.account.one_time_keys["curve25519"].values())[0]
        bob.account.mark_keys_as_published()

        alice.create_session(one_time, bob_device.curve25519)

        # Let us pickle our session with bob here so we can later unpickle it
        # and wedge our session.
        alice_pickle = alice.session_store[bob_device.curve25519][0].pickle("")

        # Share a initial olm encrypted message
        _, to_device = alice.share_group_session(
            TEST_ROOM, [bob.user_id], ignore_unverified_devices=True
        )

        outbound_session = alice.outbound_group_sessions[TEST_ROOM]

        olm_message = self.olm_message_to_event(to_device, bob, alice)

        # Pass the to-device event to bob and make sure we get the right events
        event = ToDeviceEvent.parse_event(olm_message)
        assert isinstance(event, OlmEvent)
        decrypted_event = bob.decrypt_event(event)
        assert isinstance(decrypted_event, RoomKeyEvent)

        # Make sure bob got the room-key
        assert bob.inbound_group_store
        bob_session = bob.inbound_group_store.get(
            TEST_ROOM, alice_device.curve25519, outbound_session.id
        )

        assert bob_session.id == outbound_session.id

        # Now bob shares a room-key with alice
        _, to_device = bob.share_group_session(
            TEST_ROOM, [alice.user_id], ignore_unverified_devices=True
        )

        olm_message = self.olm_message_to_event(to_device, alice, bob)
        event = ToDeviceEvent.parse_event(olm_message)
        assert isinstance(event, OlmEvent)
        decrypted_event = alice.decrypt_event(event)
        assert isinstance(decrypted_event, RoomKeyEvent)

        # Let us wedge the session now
        session = alice.session_store[bob_device.curve25519][0]
        alice.session_store[bob_device.curve25519][0] = Session.from_pickle(
            alice_pickle, session.creation_time, "", session.use_time
        )

        alice.rotate_outbound_group_session(TEST_ROOM)

        # Try to share a room-key now
        _, to_device = alice.share_group_session(
            TEST_ROOM, [bob.user_id], ignore_unverified_devices=True
        )

        # Set the creation time to be older than an hour, otherwise we will not
        # be able to unwedge the session.
        alice_session = bob.session_store.get(alice_device.curve25519)
        alice_session.creation_time = datetime.now() - timedelta(hours=2)

        olm_message = self.olm_message_to_event(to_device, bob, alice)
        # Pass the to-device event to bob and make sure we get the right events
        event = ToDeviceEvent.parse_event(olm_message)
        assert isinstance(event, OlmEvent)
        decrypted_event = bob.decrypt_event(event)

        # Make sure that decryption failed
        assert decrypted_event is None

        # Make sure that we have queued a m.dummy message to be sent out as a
        # to-device message

        assert alice_device in bob.wedged_devices

        # Bob should now claim new keys from alice, we're simulating this over
        # here since the olm machine doesn't know how to do requests.
        to_share = alice.share_keys()
        one_time_key = list(to_share["one_time_keys"].items())[0]

        key_claim_dict = {
            "one_time_keys": {
                alice.user_id: {
                    alice.device_id: {one_time_key[0]: one_time_key[1]},
                },
            },
            "failures": {},
        }

        response = KeysClaimResponse.from_dict(key_claim_dict, TEST_ROOM)

        assert not bob.outgoing_to_device_messages

        assert isinstance(response, KeysClaimResponse)
        bob.handle_response(response)

        # After we claimed the keys a new Olm session will be created and a
        # to-device message will be prepared for alice.
        assert bob.outgoing_to_device_messages

        message = bob.outgoing_to_device_messages[0]

        assert message.type == "m.room.encrypted"
        assert message.recipient == alice.user_id
        assert message.recipient_device == alice.device_id

        # Forward the message to alice.
        event = ToDeviceEvent.parse_event(
            self.olm_message_to_event(message.as_dict(), alice, bob)
        )

        assert isinstance(event, OlmEvent)

        # Take out our currently used session for bob.
        wedged_session = alice.session_store.get(bob_device.curve25519)
        decrypted_event = alice.decrypt_event(event)

        assert isinstance(decrypted_event, DummyEvent)

        # Check that the dummy event created a new Olm session and that it is
        # the preferred one.
        new_session = alice.session_store.get(bob_device.curve25519)
        assert wedged_session.use_time < new_session.use_time
        assert wedged_session != new_session

        # Try to mark the device again to be unwedged, this should fail since
        # our creation time isn't old enough.
        alice._mark_device_for_unwedging(alice_device.user_id, alice_device.curve25519)
        assert alice_device not in bob.wedged_devices

    def test_device_renaming(self, olm_account):
        parsed_dict = TestClass._load_response("tests/data/keys_query.json")
        response = KeysQueryResponse.from_dict(parsed_dict)

        assert isinstance(response, KeysQueryResponse)

        olm_account.handle_response(response)
        device = olm_account.device_store["@alice:example.org"]["JLAFKJWSCS"]

        assert device.ed25519 == "nE6W2fCblxDcOFmeEtCHNl8/l8bXcu7GKyAswA4r3mM"
        assert device.display_name == "Alice's mobile phone"

        parsed_dict["device_keys"]["@alice:example.org"]["JLAFKJWSCS"]["unsigned"][
            "device_display_name"
        ] = "Phoney"

        response = KeysQueryResponse.from_dict(parsed_dict)
        olm_account.handle_response(response)
        assert device.display_name == "Phoney"

    def test_replay_attack_protection(self, olm_account, bob_account):
        alice = olm_account
        bob = bob_account

        alice_device = OlmDevice(
            alice.user_id, alice.device_id, alice.account.identity_keys
        )
        bob_device = OlmDevice(bob.user_id, bob.device_id, bob.account.identity_keys)

        alice.device_store.add(bob_device)
        bob.device_store.add(alice_device)

        bob.account.generate_one_time_keys(1)
        one_time = list(bob.account.one_time_keys["curve25519"].values())[0]
        bob.account.mark_keys_as_published()

        alice.create_session(one_time, bob_device.curve25519)

        # Share a initial olm encrypted message
        _, to_device = alice.share_group_session(
            TEST_ROOM, [bob.user_id], ignore_unverified_devices=True
        )

        outbound_session = alice.outbound_group_sessions[TEST_ROOM]
        outbound_session.shared = True

        olm_message = self.olm_message_to_event(to_device, bob, alice)

        # Pass the to-device event to bob and make sure we get the right events
        event = ToDeviceEvent.parse_event(olm_message)
        assert isinstance(event, OlmEvent)
        decrypted_event = bob.decrypt_event(event)
        assert isinstance(decrypted_event, RoomKeyEvent)

        message = {
            "type": "m.room.message",
            "content": {"msgtype": "m.text", "body": "It's a secret to everybody."},
        }
        encrypted_content = alice.group_encrypt(TEST_ROOM, message)

        encrypted_message = {
            "event_id": "!event_id",
            "type": "m.room.encrypted",
            "sender": alice.user_id,
            "origin_server_ts": int(time.time()),
            "content": encrypted_content,
            "room_id": TEST_ROOM,
        }
        event = MegolmEvent.from_dict(encrypted_message)

        decrypted_event = bob.decrypt_event(event)
        assert decrypted_event.body == message["content"]["body"]

        # Let us now replay the event.

        encrypted_message["event_id"] = "!new_event_id"
        event = MegolmEvent.from_dict(encrypted_message)

        with pytest.raises(EncryptionError):
            bob.decrypt_megolm_event(event)

        encrypted_message["event_id"] = "!event_id"
        old_time = encrypted_message["origin_server_ts"]
        encrypted_message["origin_server_ts"] += 100
        event = MegolmEvent.from_dict(encrypted_message)

        with pytest.raises(EncryptionError):
            bob.decrypt_megolm_event(event)

        # Let us now check that normal messages from the room history decrypt
        # again.
        encrypted_message["origin_server_ts"] = old_time
        event = MegolmEvent.from_dict(encrypted_message)

        decrypted_event = bob.decrypt_event(event)

        assert decrypted_event.body == message["content"]["body"]

    def test_key_forwards_with_ourselves(self, alice_account_pair):
        alice, bob = alice_account_pair

        bob_device = alice.device_store[bob.user_id][bob.device_id]

        bob.account.generate_one_time_keys(1)
        one_time = list(bob.account.one_time_keys["curve25519"].values())[0]
        bob.account.mark_keys_as_published()

        alice.create_session(one_time, bob_device.curve25519)

        _, to_device = alice.share_group_session(
            TEST_ROOM, [bob.user_id], ignore_unverified_devices=True
        )

        # Setup a working olm session by sharing a key from alice to bob
        olm_message = self.olm_message_to_event(to_device, bob, alice)
        event = ToDeviceEvent.parse_event(olm_message)
        bob.decrypt_event(event)

        # Bob shares a room session as well but alice never receives the
        # session.
        bob.create_outbound_group_session(TEST_ROOM, shared_history=True)
        bob.share_group_session(
            TEST_ROOM, [alice.user_id], ignore_unverified_devices=True
        )

        session = bob.outbound_group_sessions[TEST_ROOM]
        session.shared = True
        session.users_shared_with.add((alice.user_id, alice.device_id))

        message = {
            "type": "m.room.message",
            "content": {"msgtype": "m.text", "body": "It's a secret to everybody."},
        }
        encrypted_content = bob.group_encrypt(TEST_ROOM, message)

        encrypted_message = {
            "event_id": "!event_id",
            "type": "m.room.encrypted",
            "sender": bob.user_id,
            "origin_server_ts": int(time.time()),
            "content": encrypted_content,
            "room_id": TEST_ROOM,
        }
        event = MegolmEvent.from_dict(encrypted_message)

        # Alice tries to decrypt the event but can't.
        decrypted_event = alice.decrypt_event(event)
        assert decrypted_event is None

        key_request = event.as_key_request(
            bob.user_id,
            alice.device_id,
            event.session_id,
        )

        outgoing_key_request = OutgoingKeyRequest(
            event.session_id, event.session_id, TEST_ROOM, event.algorithm
        )

        alice.outgoing_key_requests[event.session_id] = outgoing_key_request

        key_request = {
            "sender": alice.user_id,
            "type": "m.room_key_request",
            "content": key_request.as_dict()["messages"][bob.user_id]["*"],
        }

        key_request_event = RoomKeyRequest.from_dict(key_request)

        assert isinstance(key_request_event, RoomKeyRequest)

        assert not bob.outgoing_to_device_messages

        # Bob receives the event and queues it up for collection.
        bob.handle_to_device_event(key_request_event)

        assert key_request_event in bob.received_key_requests.values()

        # Convert the key request event into a to-device message.
        bob.collect_key_requests()
        # Check that the message is now queued.
        assert bob.outgoing_to_device_messages

        to_device = bob.outgoing_to_device_messages[0]

        # Let us now share the to-device message with Alice
        olm_message = self.olm_message_to_event(to_device.as_dict(), alice, bob)
        forwarded_key_event = ToDeviceEvent.parse_event(olm_message)

        assert isinstance(forwarded_key_event, OlmEvent)

        # Decrypt the olm event and check that we received a forwarded room
        # key.
        decrypted_event = alice.handle_to_device_event(forwarded_key_event)
        assert isinstance(decrypted_event, ForwardedRoomKeyEvent)
        assert alice.inbound_group_store.get(
            TEST_ROOM, event.sender_key, event.session_id
        ).shared_history

        # Alice tries to decrypt the previous event again.
        decrypted_event = alice.decrypt_event(event)
        assert isinstance(decrypted_event, RoomMessageText)
        assert decrypted_event.body == "It's a secret to everybody."

    def test_key_forwards_missing_session(self, alice_account_pair):
        alice, bob = alice_account_pair
        bob.create_outbound_group_session(TEST_ROOM)

        alice_device = bob.device_store[alice.user_id][alice.device_id]

        session = bob.outbound_group_sessions[TEST_ROOM]
        session.shared = True

        message = {
            "type": "m.room.message",
            "content": {"msgtype": "m.text", "body": "It's a secret to everybody."},
        }
        encrypted_content = bob.group_encrypt(TEST_ROOM, message)

        encrypted_message = {
            "event_id": "!event_id",
            "type": "m.room.encrypted",
            "sender": bob.user_id,
            "origin_server_ts": int(time.time()),
            "content": encrypted_content,
            "room_id": TEST_ROOM,
        }
        event = MegolmEvent.from_dict(encrypted_message)

        # Alice tries to decrypt the event but can't.
        decrypted_event = alice.decrypt_event(event)
        assert decrypted_event is None

        key_request = event.as_key_request(
            bob.user_id,
            alice.device_id,
            event.session_id,
        )

        outgoing_key_request = OutgoingKeyRequest(
            event.session_id, event.session_id, TEST_ROOM, event.algorithm
        )

        alice.outgoing_key_requests[event.session_id] = outgoing_key_request

        key_request = {
            "sender": alice.user_id,
            "type": "m.room_key_request",
            "content": key_request.as_dict()["messages"][bob.user_id]["*"],
        }

        key_request_event = RoomKeyRequest.from_dict(key_request)

        assert isinstance(key_request_event, RoomKeyRequest)

        assert not bob.outgoing_to_device_messages

        # Bob receives the event and queues it up for collection.
        bob.handle_to_device_event(key_request_event)

        assert key_request_event in bob.received_key_requests.values()

        # Convert the key request event into a to-device message.
        bob.collect_key_requests()
        # Check that the message is not queued. We are missing a Olm session.
        assert not bob.outgoing_to_device_messages

        assert alice_device in bob.key_request_devices_no_session
        assert (
            key_request_event
            in bob.key_requests_waiting_for_session[
                alice_device.user_id, alice_device.id
            ].values()
        )

        # Let us do a key claim request.
        to_share = alice.share_keys()
        one_time_key = list(to_share["one_time_keys"].items())[0]

        key_claim_dict = {
            "one_time_keys": {
                alice.user_id: {
                    alice.device_id: {one_time_key[0]: one_time_key[1]},
                },
            },
            "failures": {},
        }

        response = KeysClaimResponse.from_dict(key_claim_dict)
        bob.handle_response(response)

        # We got a session now, the device is not waiting for a session anymore
        assert alice_device not in bob.key_request_devices_no_session
        # The key request is neither waiting for a session anymore.
        assert (
            key_request_event
            not in bob.key_requests_waiting_for_session[
                alice_device.user_id, alice_device.id
            ].values()
        )
        # The key request is now waiting to be collected again.
        assert key_request_event in bob.received_key_requests.values()

        # Let us collect it now.
        bob.collect_key_requests()

        # We found a to-device message now.
        to_device = bob.outgoing_to_device_messages[0]

        # Let us now share the to-device message with Alice
        olm_message = self.olm_message_to_event(to_device.as_dict(), alice, bob)
        forwarded_key_event = ToDeviceEvent.parse_event(olm_message)

        assert isinstance(forwarded_key_event, OlmEvent)

        # Decrypt the olm event and check that we received a forwarded room
        # key.
        decrypted_event = alice.handle_to_device_event(forwarded_key_event)
        assert isinstance(decrypted_event, ForwardedRoomKeyEvent)

        # Alice tries to decrypt the previous event again.
        decrypted_event = alice.decrypt_event(event)
        assert isinstance(decrypted_event, RoomMessageText)
        assert decrypted_event.body == "It's a secret to everybody."

    def test_key_forward_untrusted_device(self, alice_account_pair):
        alice, bob = alice_account_pair

        alice_device = bob.device_store[alice.user_id][alice.device_id]
        bob_device = alice.device_store[bob.user_id][bob.device_id]

        bob.unverify_device(alice_device)

        bob.account.generate_one_time_keys(1)
        one_time = list(bob.account.one_time_keys["curve25519"].values())[0]
        bob.account.mark_keys_as_published()

        alice.create_session(one_time, bob_device.curve25519)

        _, to_device = alice.share_group_session(
            TEST_ROOM, [bob.user_id], ignore_unverified_devices=True
        )

        # Setup a working olm session by sharing a key from alice to bob
        olm_message = self.olm_message_to_event(to_device, bob, alice)
        event = ToDeviceEvent.parse_event(olm_message)
        bob.decrypt_event(event)

        # Bob shares a room session as well but alice never receives the
        # session.
        bob.share_group_session(
            TEST_ROOM, [alice.user_id], ignore_unverified_devices=True
        )

        session = bob.outbound_group_sessions[TEST_ROOM]
        session.shared = True
        session.users_shared_with.add((alice.user_id, alice.device_id))

        message = {
            "type": "m.room.message",
            "content": {"msgtype": "m.text", "body": "It's a secret to everybody."},
        }
        encrypted_content = bob.group_encrypt(TEST_ROOM, message)

        encrypted_message = {
            "event_id": "!event_id",
            "type": "m.room.encrypted",
            "sender": bob.user_id,
            "origin_server_ts": int(time.time()),
            "content": encrypted_content,
            "room_id": TEST_ROOM,
        }
        event = MegolmEvent.from_dict(encrypted_message)

        # Alice tries to decrypt the event but can't.
        decrypted_event = alice.decrypt_event(event)
        assert decrypted_event is None

        key_request = event.as_key_request(
            bob.user_id,
            alice.device_id,
            event.session_id,
        )

        outgoing_key_request = OutgoingKeyRequest(
            event.session_id, event.session_id, TEST_ROOM, event.algorithm
        )

        alice.outgoing_key_requests[event.session_id] = outgoing_key_request

        key_request = {
            "sender": alice.user_id,
            "type": "m.room_key_request",
            "content": key_request.as_dict()["messages"][bob.user_id]["*"],
        }

        key_request_event = RoomKeyRequest.from_dict(key_request)

        assert isinstance(key_request_event, RoomKeyRequest)

        assert not bob.outgoing_to_device_messages

        # Bob receives the event and queues it up for collection.
        bob.handle_to_device_event(key_request_event)

        assert key_request_event in bob.received_key_requests.values()

        # Convert the key request event into a to-device message.
        collected_requests = bob.collect_key_requests()
        # The message could not be queued because the device is not trusted
        assert not bob.outgoing_to_device_messages
        assert key_request_event in bob.key_request_from_untrusted.values()
        assert key_request_event in collected_requests

        # Let us try to continue the key share without verifying the device.
        assert not bob.continue_key_share(key_request_event)

        # Let us now verify the device and tell our Olm machine that we should
        # resume.
        bob.verify_device(alice_device)
        assert bob.continue_key_share(key_request_event)
        assert key_request_event not in bob.key_request_from_untrusted.values()

        # There is now a key queued up to be sent as a to-device message.
        assert bob.outgoing_to_device_messages
        to_device = bob.outgoing_to_device_messages[0]

        # Let us now share the to-device message with Alice
        olm_message = self.olm_message_to_event(to_device.as_dict(), alice, bob)
        forwarded_key_event = ToDeviceEvent.parse_event(olm_message)

        assert isinstance(forwarded_key_event, OlmEvent)

        # Decrypt the olm event and check that we received a forwarded room
        # key.
        decrypted_event = alice.handle_to_device_event(forwarded_key_event)
        assert isinstance(decrypted_event, ForwardedRoomKeyEvent)

        # Alice tries to decrypt the previous event again.
        decrypted_event = alice.decrypt_event(event)
        assert isinstance(decrypted_event, RoomMessageText)
        assert decrypted_event.body == "It's a secret to everybody."

    def test_key_forward_cancelling(self, olm_account, bob_account):
        alice = olm_account
        bob = bob_account
        bob.user_id = alice.user_id

        alice_device = OlmDevice(
            alice.user_id, alice.device_id, alice.account.identity_keys
        )
        bob_device = OlmDevice(bob.user_id, bob.device_id, bob.account.identity_keys)

        alice.device_store.add(bob_device)
        bob.device_store.add(alice_device)
        bob.verify_device(alice_device)

        bob.create_outbound_group_session(TEST_ROOM)
        session = bob.outbound_group_sessions[TEST_ROOM]
        session.shared = True

        message = {
            "type": "m.room.message",
            "content": {"msgtype": "m.text", "body": "It's a secret to everybody."},
        }
        encrypted_content = bob.group_encrypt(TEST_ROOM, message)

        encrypted_message = {
            "event_id": "!event_id",
            "type": "m.room.encrypted",
            "sender": bob.user_id,
            "origin_server_ts": int(time.time()),
            "content": encrypted_content,
            "room_id": TEST_ROOM,
        }
        event = MegolmEvent.from_dict(encrypted_message)

        # Alice tries to decrypt the event but can't.
        decrypted_event = alice.decrypt_event(event)
        assert decrypted_event is None

        key_request = event.as_key_request(
            bob.user_id,
            alice.device_id,
            event.session_id,
        )

        outgoing_key_request = OutgoingKeyRequest(
            event.session_id, event.session_id, TEST_ROOM, event.algorithm
        )

        alice.outgoing_key_requests[event.session_id] = outgoing_key_request

        key_request = {
            "sender": alice.user_id,
            "type": "m.room_key_request",
            "content": key_request.as_dict()["messages"][bob.user_id]["*"],
        }

        key_request_event = RoomKeyRequest.from_dict(key_request)

        assert isinstance(key_request_event, RoomKeyRequest)

        assert not bob.outgoing_to_device_messages

        cancellation = RoomKeyRequestCancellation(
            {},
            key_request_event.sender,
            key_request_event.requesting_device_id,
            key_request_event.request_id,
        )

        # Bob receives the event and queues it up for collection.
        bob.handle_to_device_event(key_request_event)
        assert key_request_event in bob.received_key_requests.values()
        # Cancel the request immediately.
        bob.handle_to_device_event(cancellation)
        assert key_request_event not in bob.received_key_requests.values()

        # Bob receives the event again
        bob.handle_to_device_event(key_request_event)

        # This time we collect the event.
        assert cancellation not in bob.collect_key_requests()
        # Check that the message is not queued. We are missing a Olm session.
        assert not bob.outgoing_to_device_messages

        assert alice_device in bob.key_request_devices_no_session
        assert (
            key_request_event
            in bob.key_requests_waiting_for_session[
                alice_device.user_id, alice_device.id
            ].values()
        )

        # We cancel again.
        bob.handle_to_device_event(cancellation)
        assert cancellation not in bob.collect_key_requests()

        assert alice_device not in bob.key_request_devices_no_session
        assert (
            key_request_event
            not in bob.key_requests_waiting_for_session[
                alice_device.user_id, alice_device.id
            ].values()
        )

        # Let us do another round
        bob.handle_to_device_event(key_request_event)
        bob.collect_key_requests()

        # Let us do a key claim request.
        to_share = alice.share_keys()
        one_time_key = list(to_share["one_time_keys"].items())[0]

        key_claim_dict = {
            "one_time_keys": {
                alice.user_id: {
                    alice.device_id: {one_time_key[0]: one_time_key[1]},
                },
            },
            "failures": {},
        }

        response = KeysClaimResponse.from_dict(key_claim_dict)
        bob.handle_response(response)

        # We got a session now, the device is not waiting for a session anymore
        assert alice_device not in bob.key_request_devices_no_session
        # The key request is neither waiting for a session anymore.
        assert (
            key_request_event
            not in bob.key_requests_waiting_for_session[
                alice_device.user_id, alice_device.id
            ].values()
        )
        # The key request is now waiting to be collected again.
        assert key_request_event in bob.received_key_requests.values()

        # Remove trust before collection to exercise unverified cancellation.
        bob.unverify_device(alice_device)
        bob.collect_key_requests()

        # Still no, device isn't verified.
        assert not bob.outgoing_to_device_messages
        assert key_request_event in bob.key_request_from_untrusted.values()

        # Cancel again, now we're going to get the cancellation event in the
        # collect output
        bob.handle_to_device_event(cancellation)
        assert cancellation in bob.collect_key_requests()

        # Let us finally check out if bob can also reject the sharing of the
        # key.
        bob.handle_to_device_event(key_request_event)
        event_for_user = bob.collect_key_requests()[0]
        assert not bob.outgoing_to_device_messages
        assert key_request_event in bob.key_request_from_untrusted.values()

        assert bob.cancel_key_share(event_for_user)
        assert key_request_event not in bob.key_request_from_untrusted.values()

    def test_invalid_key_requests(self, olm_account, bob_account):
        alice = olm_account
        bob = bob_account

        alice_device = OlmDevice(
            alice.user_id, alice.device_id, alice.account.identity_keys
        )
        bob_device = OlmDevice(bob.user_id, bob.device_id, bob.account.identity_keys)

        alice.device_store.add(bob_device)
        bob.device_store.add(alice_device)
        # bob.verify_device(alice_device)

        bob.create_outbound_group_session(TEST_ROOM)
        session = bob.outbound_group_sessions[TEST_ROOM]
        session.shared = True

        message = {
            "type": "m.room.message",
            "content": {"msgtype": "m.text", "body": "It's a secret to everybody."},
        }
        encrypted_content = bob.group_encrypt(TEST_ROOM, message)

        encrypted_message = {
            "event_id": "!event_id",
            "type": "m.room.encrypted",
            "sender": bob.user_id,
            "origin_server_ts": int(time.time()),
            "content": encrypted_content,
            "room_id": TEST_ROOM,
        }
        event = MegolmEvent.from_dict(encrypted_message)

        # Alice tries to decrypt the event but can't.
        decrypted_event = alice.decrypt_event(event)
        assert decrypted_event is None

        key_request = event.as_key_request(
            bob.user_id,
            alice.device_id,
            event.session_id,
        )

        outgoing_key_request = OutgoingKeyRequest(
            event.session_id, event.session_id, TEST_ROOM, event.algorithm
        )

        alice.outgoing_key_requests[event.session_id] = outgoing_key_request

        key_request = {
            "sender": alice.user_id,
            "type": "m.room_key_request",
            "content": key_request.as_dict()["messages"][bob.user_id]["*"],
        }

        key_request_event = RoomKeyRequest.from_dict(key_request)

        assert isinstance(key_request_event, RoomKeyRequest)

        assert not bob.outgoing_to_device_messages

        key_request_event.session_id = "fake_id"

        bob.handle_to_device_event(key_request_event)
        assert key_request_event in bob.received_key_requests.values()
        assert not bob.outgoing_to_device_messages
        bob.collect_key_requests()
        assert not bob.outgoing_to_device_messages

        key_request_event.session_id = session.id
        key_request_event.requesting_device_id = "FAKE_ID"

        bob.handle_to_device_event(key_request_event)
        assert key_request_event in bob.received_key_requests.values()
        assert not bob.outgoing_to_device_messages
        bob.collect_key_requests()
        assert not bob.outgoing_to_device_messages

        alice_device.deleted = True
        key_request_event.requesting_device_id = alice.device_id

        bob.handle_to_device_event(key_request_event)
        assert key_request_event in bob.received_key_requests.values()
        assert not bob.outgoing_to_device_messages
        bob.collect_key_requests()
        assert not bob.outgoing_to_device_messages

        bob.user_id = alice.user_id

        key_request_event.session_id = "fake_id"
        bob.handle_to_device_event(key_request_event)
        assert key_request_event in bob.received_key_requests.values()
        assert not bob.outgoing_to_device_messages
        bob.collect_key_requests()
        assert not bob.outgoing_to_device_messages

        key_request_event.session_id = session.id
        key_request_event.requesting_device_id = "FAKE_ID"

        bob.handle_to_device_event(key_request_event)
        assert key_request_event in bob.received_key_requests.values()
        assert not bob.outgoing_to_device_messages
        bob.collect_key_requests()
        assert not bob.outgoing_to_device_messages


def test_unverified_own_device_without_session_is_collected_before_claim(
    alice_account_pair,
):
    recipient, sender = alice_account_pair
    recipient_device = sender.device_store[recipient.user_id][recipient.device_id]
    sender.unverify_device(recipient_device)
    sender.create_outbound_group_session(TEST_ROOM)
    group = sender.outbound_group_sessions[TEST_ROOM]
    group.shared = True
    encrypted = sender.group_encrypt(
        TEST_ROOM,
        {
            "type": "m.room.message",
            "content": {"msgtype": "m.text", "body": "verified secret"},
        },
    )
    request = RoomKeyRequest.from_dict(
        {
            "type": "m.room_key_request",
            "sender": recipient.user_id,
            "content": {
                "action": "request",
                "request_id": group.id,
                "requesting_device_id": recipient.device_id,
                "body": {
                    "algorithm": "m.megolm.v1.aes-sha2",
                    "room_id": TEST_ROOM,
                    "session_id": group.id,
                    "sender_key": sender.account.identity_keys["curve25519"],
                },
            },
        }
    )
    sender.handle_to_device_event(request)
    assert sender.collect_key_requests() == [request]
    assert sender.get_active_key_requests(recipient.user_id, recipient.device_id) == [
        request
    ]
    cancellation = RoomKeyRequestCancellation(
        {}, request.sender, request.requesting_device_id, request.request_id
    )
    sender.handle_to_device_event(cancellation)
    assert sender.collect_key_requests() == [cancellation]
    assert sender.get_active_key_requests(recipient.user_id, recipient.device_id) == []
    assert sender.key_request_devices_no_session == []
    assert sender.outgoing_to_device_messages == []
    sender.handle_to_device_event(request)
    assert sender.collect_key_requests() == [request]
    assert not sender.continue_key_share(request)
    assert sender.key_request_devices_no_session == []
    assert not any(sender.key_requests_waiting_for_session.values())
    assert sender.outgoing_to_device_messages == []
    assert sender.session_store.get(recipient_device.curve25519) is None

    sender.verify_device(recipient_device)
    assert sender.continue_key_share(request)
    assert sender.key_request_devices_no_session == [recipient_device]
    assert sender.outgoing_to_device_messages == []
    recipient.account.generate_one_time_keys(1)
    response = KeysClaimResponse.from_dict(
        {
            "failures": {},
            "one_time_keys": {
                recipient.user_id: {
                    recipient.device_id: recipient.share_keys()["one_time_keys"]
                }
            },
        }
    )
    sender.handle_response(response)
    assert sender.collect_key_requests() == []
    assert len(sender.outgoing_to_device_messages) == 1
    recipient.outgoing_key_requests[group.id] = OutgoingKeyRequest(
        group.id, group.id, TEST_ROOM, "m.megolm.v1.aes-sha2"
    )
    forwarded = ToDeviceEvent.parse_event(
        TestClass.olm_message_to_event(
            sender.outgoing_to_device_messages[0].as_dict(), recipient, sender
        )
    )
    assert type(recipient.decrypt_event(forwarded)) is ForwardedRoomKeyEvent
    event = MegolmEvent.from_dict(
        {
            "type": "m.room.encrypted",
            "sender": sender.user_id,
            "event_id": "$verified",
            "origin_server_ts": 1,
            "room_id": TEST_ROOM,
            "content": encrypted,
        }
    )
    assert recipient.decrypt_event(event).body == "verified secret"
