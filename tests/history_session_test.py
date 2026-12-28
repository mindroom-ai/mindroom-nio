import gzip
import json
from pathlib import Path
from uuid import UUID

import pytest

from nio.crypto import InboundGroupSession, Olm, OutboundGroupSession
from nio.durable.store import DurableStore
from nio.store import DefaultStore, SqliteStore
from nio.store._filename import default_store_filename

USER = "@alice:example.org"
DEVICE = "ALICE"
ROOM = "!room:example.org"


@pytest.mark.parametrize("label", ["default", "sqlite", "adopted"])
def test_upgrade_v10(tmp_path, label):
    # Real stores saved by be59d1f2; each has one direct and one forwarded key.
    fixtures = Path(__file__).parent / "data" / "history-v10"
    database = tmp_path / default_store_filename(USER, DEVICE, "db")
    database.write_bytes(gzip.decompress((fixtures / f"{label}.db.gz").read_bytes()))
    messages = json.loads((fixtures / "messages.json").read_bytes())[label]
    for opening in range(2):
        durable = None
        if label == "adopted":
            durable = DurableStore(
                tmp_path,
                user_id=USER,
                device_id=DEVICE,
                consumer_id=UUID(int=1),
                pickle_key="fixture",
            )
            store = durable.matrix
        else:
            cls = DefaultStore if label == "default" else SqliteStore
            store = cls(USER, DEVICE, str(tmp_path), pickle_key="fixture")
        assert store._get_store_version() == 11
        curve = store.load_account().identity_keys["curve25519"]
        sessions = store.load_inbound_group_sessions()
        for index, (session_id, ciphertext) in enumerate(messages):
            session = sessions.get(ROOM, curve, session_id)
            assert session.decrypt(ciphertext) == (f"message {index}", 0)
            assert session.forwarding_chain == ([curve] if index else [])
            assert session.shared_history is False
            assert session.shared_by is None
        if durable:
            durable.close()
        else:
            store.database.close()
        if opening == 0:
            upgraded = database.read_bytes()
        else:
            assert database.read_bytes() == upgraded


@pytest.mark.parametrize("before", ["bundle", "forwarded", "direct"])
@pytest.mark.parametrize("after", ["bundle", "forwarded", "direct"])
def test_merge_keeps_earliest_ratchet_and_best_origin(tmp_path, before, after):
    store = SqliteStore(USER, DEVICE, str(tmp_path))
    olm = Olm(USER, DEVICE, store)
    outbound = OutboundGroupSession()
    outbound.mark_as_shared()

    def make(kind, mark, signing):
        direct = InboundGroupSession(outbound.session_key, signing, "sender", ROOM)
        if kind == "direct":
            direct.shared_history = mark
            return direct
        return InboundGroupSession.import_session(
            direct.export_session(direct.first_known_index),
            signing,
            "sender",
            ROOM,
            [f"via-{signing}"],
            shared_history=mark,
            shared_by="@bob:example.org" if kind == "bundle" else None,
        )

    old = make(before, True, "first")
    olm.merge_inbound_group_session(old)
    assert olm.inbound_group_store.get(ROOM, "sender", old.id) is old
    first = outbound.encrypt("first")
    new = make(after, False, "second")
    olm.merge_inbound_group_session(new)
    second = outbound.encrypt("second")
    ranks = ["bundle", "forwarded", "direct"]
    origin = new if ranks.index(after) > ranks.index(before) else old
    store.database.close()
    reopened = SqliteStore(USER, DEVICE, str(tmp_path))
    merged = reopened.load_inbound_group_sessions().get(ROOM, "sender", old.id)
    assert merged.decrypt(first) == ("first", 0)
    assert merged.decrypt(second) == ("second", 1)
    assert (merged.ed25519, merged.forwarding_chain, merged.shared_by) == (
        origin.ed25519,
        origin.forwarding_chain,
        origin.shared_by,
    )
    assert merged.shared_history is origin.shared_history
    reopened.database.close()
