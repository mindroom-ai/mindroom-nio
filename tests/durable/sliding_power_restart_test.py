"""Canonical room power must win over older member snapshots on restart."""

import json

import pytest

from nio import BadEvent, Client, UnknownBadEvent
from nio.client.sliding_sync import iter_sliding_sync
from nio.durable.codec import restore_event
from nio.responses import SlidingSyncResponse, SlidingSyncRoom
from nio.rooms import MatrixRoom

from .client_test import ROOM, USER, open_session
from .recovery_test import member
from .sliding_test import settings, settle, window

POWER = {
    "type": "m.room.power_levels",
    "state_key": "",
    "event_id": "$power",
    "sender": USER,
    "origin_server_ts": 1,
    "content": {"users": {USER: 75}},
}


@pytest.mark.asyncio
async def test_deleted_power_state_does_not_restore_old_member_level(tmp_path):
    session = open_session(tmp_path, config=settings())
    try:
        await session._accept_response(window(state=[POWER, member("$join", "join")]))
        await settle(session)
        assert session.client.rooms[ROOM].users[USER].power_level == 75
        deleted = json.dumps(
            {
                "pos": "p2",
                "rooms": {
                    ROOM: {
                        "required_state": [
                            {"type": "m.room.power_levels", "state_key": ""}
                        ]
                    }
                },
            }
        ).encode()
        await session._accept_response(deleted)
        await settle(session)
        room = session.client.rooms[ROOM]
        assert room.users[USER].power_level == 0
        assert room.power_levels.get_user_level(USER) == 0
    finally:
        await session.close()
    reopened = open_session(tmp_path, config=settings())
    try:
        room = reopened.client.rooms[ROOM]
        assert room.power_levels.get_user_level(USER) == 0
        assert room.users[USER].power_level == 0
    finally:
        await reopened.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "state_key", ["", "other", None], ids=["unusable", "unusable-other-key", "absent"]
)
async def test_initial_snapshot_distinguishes_unusable_and_absent_state(
    tmp_path, state_key
):
    name = POWER | {
        "type": "m.room.name",
        "event_id": "$name",
        "content": {"name": "Known room"},
    }
    session = open_session(tmp_path, config=settings())
    try:
        await session._accept_response(
            window(state=[POWER, name, member("$join", "join")])
        )
        await settle(session)
    finally:
        await session.close()

    reopened = open_session(tmp_path, config=settings())
    try:
        room = reopened.client.rooms[ROOM]
        assert (room.name, room.power_levels.get_user_level(USER)) == ("Known room", 75)
        state = [member("$join-now", "join")]
        if state_key is not None:
            state.extend(
                [
                    POWER | {"event_id": "$bad-power", "content": {"users": []}},
                    {
                        "type": "m.room.name",
                        "state_key": state_key,
                        "content": {"name": []},
                    },
                ]
            )
        await reopened._accept_response(window(pos="p2", state=state))
        records = await settle(reopened)
        room = reopened.client.rooms[ROOM]
        expected_name = "Known room" if state_key == "" else None
        expected_power = 75 if state_key is not None else 0
        assert (
            room.name,
            room.power_levels.get_user_level(USER),
            room.users[USER].power_level,
        ) == (expected_name, expected_power, expected_power)
        if state_key is not None:
            assert [
                type(restore_event(record))
                for record in records
                if record.source.get("type") in ("m.room.name", "m.room.power_levels")
            ] == [BadEvent, UnknownBadEvent]
    finally:
        await reopened.close()


def test_initial_snapshot_ignores_non_string_bad_event_type():
    client = Client(USER)
    room = client.rooms[ROOM] = MatrixRoom(ROOM, USER)
    room.name = "Old room"
    response = SlidingSyncResponse(
        "p1",
        rooms={
            ROOM: SlidingSyncRoom(
                initial=True,
                required_state=[UnknownBadEvent({"type": [], "state_key": ""})],
            )
        },
    )
    list(iter_sliding_sync(client, response))
    assert room.name is None
