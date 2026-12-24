import asyncio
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
async def test_sliding_default_visibility_requires_fresh_initial_state(tmp_path):
    config = settings(room_subscriptions={ROOM: {}})
    session = open_session(tmp_path, config=config)
    try:
        request = json.loads(session._sliding.request(0)[2])
        selectors = request["room_subscriptions"][ROOM]["required_state"]
        assert ["m.room.history_visibility", ""] in selectors
        joined = [member("$join", "join"), ENCRYPTION]
        await session._accept_response(window(state=joined))
        await settle(session)
        assert session.client._room_shares_history(ROOM)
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


@pytest.mark.asyncio
async def test_pending_history_batch_survives_reopen(tmp_path, monkeypatch):
    from nio.durable import RecordKind, SyncRecord

    session = open_session(tmp_path)
    async with session._store.async_transaction(phase="history"):
        session._store.publish(
            (SyncRecord(RecordKind.ROOM_HISTORY, ROOM, {"sender": USER}),)
        )
    await session.close()
    reopened = open_session(tmp_path)
    try:
        entered = asyncio.Event()
        wait = reopened._changed.wait

        async def blocked_on_ack():
            entered.set()
            await wait()

        monkeypatch.setattr(reopened._changed, "wait", blocked_on_ack)
        async with asyncio.TaskGroup() as tasks:
            waiter = tasks.create_task(reopened.wait_for_room_history(ROOM))
            await asyncio.wait_for(entered.wait(), 2)
            assert not waiter.done()
            await reopened.ack(await reopened.next_batch())
            await asyncio.wait_for(waiter, 2)
    finally:
        await reopened.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["classic-state", "classic-timeline", "sliding"])
async def test_unusable_visibility_rotates_and_persists_until_valid(tmp_path, path):
    sliding = path == "sliding"
    config = settings() if sliding else None
    session = open_session(tmp_path, config=config)

    async def sync(session, token, event=None, *, initial=False):
        state = [member(f"$join-{token}", "join"), ENCRYPTION] if initial else []
        if event is not None:
            state.append(event)
        if sliding:
            body = window(pos=token, initial=initial, state=state)
        else:
            payload = json.loads(response(token=token, messages=0))
            room = payload["rooms"]["join"][ROOM]
            room["state"]["events"] = state
            if path == "classic-timeline" and not initial:
                room["state"]["events"] = []
                room["timeline"]["events"] = state
            body = json.dumps(payload).encode()
        await session._accept_response(body)
        await settle(session)

    try:
        await sync(session, "s1", visibility("shared"), initial=True)
        for token, event in (
            ("s2", visibility("unknown")),
            ("s4", {**visibility("missing"), "content": {}}),
            (
                "s6",
                {k: v for k, v in visibility("no-content").items() if k != "content"},
            ),
        ):
            assert session.client._room_shares_history(ROOM)
            session.client.rooms[ROOM].members_synced = True
            await session.client.share_group_session(ROOM)
            session._outbound.member_cache[ROOM] = [USER]
            await sync(session, token, event)
            assert not session.poisoned
            assert session.client.rooms[ROOM].history_visibility == "joined"
            assert not session.client._room_shares_history(ROOM)
            assert ROOM not in session.client.olm.outbound_group_sessions
            assert ROOM not in session._outbound.member_cache
            if token != "s6":
                valid = visibility("world_readable") | {
                    "event_id": f"$redacted-{token}",
                    "unsigned": {"redacted_because": {"sender": USER, "content": {}}},
                }
                await sync(session, token + "-valid", valid)
                assert session.client.rooms[ROOM].history_visibility == "world_readable"
    finally:
        await session.close()

    reopened = open_session(tmp_path, config=config)
    try:
        assert reopened.client.rooms[ROOM].history_visibility == "joined"
        if sliding:
            await sync(reopened, "s7", visibility("unknown"), initial=True)
            assert reopened.client.rooms[ROOM].history_visibility == "joined"
            await sync(
                reopened, "s8", {"type": "m.room.history_visibility", "state_key": ""}
            )
            assert reopened.client.rooms[ROOM].history_visibility == "shared"
            await sync(reopened, "s9", visibility("unknown"))
            assert reopened.client.rooms[ROOM].history_visibility == "joined"
            await sync(reopened, "s10", initial=True)
            assert reopened.client.rooms[ROOM].history_visibility == "shared"
    finally:
        await reopened.close()
