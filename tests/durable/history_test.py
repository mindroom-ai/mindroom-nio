import json

import pytest

from nio.rooms import MatrixRoom

from .client_test import ROOM, USER, open_session, response
from .recipient_send_test import ENCRYPTION
from .recovery_test import member
from .sliding_test import settings, settle, window


def visibility(value):
    return {
        "type": "m.room.history_visibility",
        "state_key": "",
        "sender": USER,
        "event_id": f"$visibility-{value}",
        "origin_server_ts": 2,
        "content": {"history_visibility": value},
    }


@pytest.mark.asyncio
async def test_history_visibility_rotates_when_used(tmp_path):
    session = open_session(tmp_path)
    nio = session.client
    olm = nio.olm
    nio.rooms[ROOM] = MatrixRoom(ROOM, USER, encrypted=True)
    try:
        assert not nio._room_shares_history(ROOM)
        previous = None
        for index, value in enumerate(("joined", "shared", "joined")):
            payload = json.loads(response(token=f"s{index}", messages=0))
            room = payload["rooms"]["join"][ROOM]
            room["state"]["events"].extend([ENCRYPTION, visibility(value)])
            await session._accept_response(json.dumps(payload).encode())
            await settle(session)
            mark = nio._room_shares_history(ROOM)
            assert mark == (value == "shared")
            assert olm.should_share_group_session(ROOM, mark)
            nio.rooms[ROOM].members_synced = True
            await nio.share_group_session(ROOM)
            current = olm.outbound_group_sessions[ROOM]
            assert current is not previous
            assert current.shared_history == mark
            assert (
                olm.inbound_group_store.get(
                    ROOM, olm.account.identity_keys["curve25519"], current.id
                ).shared_history
                == mark
            )
            previous = current
        decline = member("$decline", "leave")
        decline["state_key"] = "@unknown:example.org"
        room["timeline"]["events"].append(decline)
        payload["next_batch"] = "s4"
        await session._accept_response(json.dumps(payload).encode())
        await settle(session)
        assert ROOM not in olm.outbound_group_sessions
    finally:
        await session.close()
        await nio.close()


@pytest.mark.asyncio
async def test_sliding_requires_visibility_and_fresh_initial_state(tmp_path):
    config = settings(room_subscriptions={ROOM: {}})
    session = open_session(tmp_path, config=config)
    try:
        request = json.loads(session._sliding.request(0)[2])
        selectors = request["room_subscriptions"][ROOM]["required_state"]
        assert ["m.room.history_visibility", ""] in selectors
        joined = [member("$join", "join"), ENCRYPTION]
        await session._accept_response(window(state=joined))
        await settle(session)
        assert not session.client._room_shares_history(ROOM)
        await session._accept_response(
            window(pos="p2", initial=False, state=[visibility("world_readable")])
        )
        await settle(session)
        assert session.client._room_shares_history(ROOM)
    finally:
        await session.close()
    reopened = open_session(tmp_path, config=config)
    try:
        assert not reopened.client._room_shares_history(ROOM)
    finally:
        await reopened.close()
