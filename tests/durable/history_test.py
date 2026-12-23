import asyncio
import json
from uuid import UUID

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
async def test_pending_history_batch_survives_reopen(tmp_path):
    from nio.durable import RecordKind, SyncRecord

    session = open_session(tmp_path)
    async with session._store.async_transaction(phase="history"):
        session._store.publish(
            (SyncRecord(RecordKind.ROOM_HISTORY, ROOM, {"sender": USER}),)
        )
    await session.close()
    reopened = open_session(tmp_path)
    try:
        waiter = asyncio.create_task(reopened.wait_for_room_history(ROOM))
        await reopened.wait_for_work()
        assert not waiter.done()
        await reopened.ack(await reopened.next_batch())
        await asyncio.wait_for(waiter, 1)
    finally:
        await reopened.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("after_join", [None, ROOM, "#room:example.org"])
async def test_import_history_from_inviter_and_replace_with_later_direct_key(
    tmp_path, after_join
):
    import nio
    from aiohttp import web

    from nio.crypto import OlmDevice, encrypt_attachment
    from nio.crypto.cross_signing import CrossSigningIdentity
    from nio.durable import RecordKind
    from nio.durable.codec import restore_event

    from .client_test import client
    from .runner_test import homeserver

    bob = "@bob:example.org"
    sender = nio.AsyncClient("https://example.org", bob, "BOB")
    sender.restore_login(bob, "BOB", "test-token")
    alice = open_session(tmp_path / "alice", client())
    bob_sync = open_session(tmp_path / "bob", sender)
    identity = CrossSigningIdentity.generate(bob)
    device_keys = sender.olm.share_keys()["device_keys"]
    device_keys["signatures"][bob].update(
        identity.signed_device_payload(device_keys)["signatures"][bob]
    )
    signing = {
        "master_keys": {bob: identity.master_key_payload()},
        "self_signing_keys": {bob: identity.self_signing_key_payload()},
    }
    sender.olm.create_outbound_group_session(ROOM, True)
    group = sender.olm.outbound_group_sessions[ROOM]
    group.mark_as_shared()
    sender_key = sender.olm.account.identity_keys["curve25519"]
    inbound = sender.olm.inbound_group_store.get(ROOM, sender_key, group.id)
    entry = {
        "room_id": ROOM,
        "algorithm": "m.megolm.v1.aes-sha2",
        "sender_key": sender_key,
        "session_id": group.id,
        "session_key": inbound.export_session(0),
        "sender_claimed_keys": {"ed25519": inbound.ed25519},
    }
    media, file = encrypt_attachment(json.dumps({"room_keys": [entry]}).encode())
    file["url"] = "mxc://example.org/history"
    old = sender.olm.group_encrypt(
        ROOM,
        {"type": "m.room.message", "content": {"msgtype": "m.text", "body": "old"}},
    )

    async def query(request):
        users = (await request.json())["device_keys"]
        return web.json_response(
            {"device_keys": {user: {} for user in users}, **signing}
        )

    async def http(request):
        if "/download/" in request.path:
            return web.Response(body=media)
        assert "/join/" in request.path
        return web.json_response({"room_id": ROOM})

    stopped = asyncio.Event()

    async def poll(request):
        await stopped.wait()
        return web.json_response({"next_batch": "stop"})

    with alice._store.transaction():
        alice.client.olm.account.generate_one_time_keys(1)
        alice.client.olm.account.shared = True
        alice.client.olm.save_account()
    key = next(iter(alice.client.olm.account.one_time_keys["curve25519"].values()))
    recipient = OlmDevice(USER, "ALICE", alice.client.olm.account.identity_keys)
    olm_session = sender.olm.create_session(key, recipient.curve25519)

    def to_device(kind, content, **kwargs):
        return {
            "sender": bob,
            "type": "m.room.encrypted",
            "content": sender.olm._olm_encrypt(
                olm_session, recipient, kind, content, **kwargs
            ),
        }

    bundle = to_device(
        "m.room_key_bundle",
        {"room_id": ROOM, "file": file},
        sender_device_keys=device_keys,
    )
    invite = member("$invite", "invite")
    invite["sender"] = bob
    invitation = {"invite": {ROOM: {"invite_state": {"events": [invite]}}}}

    def clear_message(olm, content=old, event_id="$old"):
        encrypted = nio.Event.parse_event(
            {
                "type": "m.room.encrypted",
                "sender": bob,
                "event_id": event_id,
                "origin_server_ts": 1,
                "content": content,
            }
        )
        return olm.decrypt_megolm_event(encrypted, ROOM)

    async def consume_bundle(session, token, rooms=None):
        await session._accept_response(
            json.dumps(
                {
                    "next_batch": token,
                    "rooms": rooms or {},
                    "to_device": {"events": [bundle]},
                }
            ).encode()
        )
        records = await settle(session)
        record = next(record for record in records if record.codec == "room_key_bundle")
        note = restore_event(record)
        assert note.room_id == ROOM
        assert "file" not in json.dumps(record.clear)

    async with homeserver(poll, query=query, membership=http) as (url, requests):
        alice.client.homeserver = url
        if after_join:
            await alice._accept_response(
                json.dumps({"next_batch": "i", "rooms": invitation}).encode()
            )
            await settle(alice)
            assert isinstance(await alice.client.join(after_join), nio.JoinResponse)
            await consume_bundle(alice, "joined-bundle")
        else:
            await consume_bundle(alice, "bundle", invitation)
            assert not alice._history.due(ROOM)
            assert not requests
            assert await alice.change_membership(
                operation_id=UUID(int=2),
                room_id=ROOM,
                previous_membership=None,
                previous_epoch=0,
                current_membership="join",
            )
        runner = asyncio.create_task(alice.run())
        try:
            async with asyncio.timeout(6):
                while True:
                    await alice.wait_for_work()
                    batch = await alice.next_batch()
                    if any(
                        record.kind == RecordKind.ROOM_HISTORY
                        for record in batch.records
                    ):
                        assert batch.records[0].source == {"sender": bob}
                        break
                    await alice.ack(batch)
            event = clear_message(alice.client.olm)
            assert (
                event.body == "old"
                and event.key_shared_by == bob
                and not event.verified
            )
            await alice.close()
            await alice.client.close()
            alice = open_session(tmp_path / "alice", client())
            assert await alice.next_batch() == batch
            await alice.ack(batch)
            await alice.wait_for_room_history(ROOM)
            key_message = to_device(
                "m.room_key",
                {
                    "room_id": ROOM,
                    "algorithm": "m.megolm.v1.aes-sha2",
                    "session_id": group.id,
                    "session_key": group.session_key,
                    "m.shared_history": True,
                },
            )
            await alice._accept_response(
                json.dumps(
                    {"next_batch": "direct", "to_device": {"events": [key_message]}}
                ).encode()
            )
            await settle(alice)
            assert clear_message(alice.client.olm).key_shared_by is None
            new = sender.olm.group_encrypt(
                ROOM,
                {
                    "type": "m.room.message",
                    "content": {"msgtype": "m.text", "body": "new"},
                },
            )
            assert clear_message(alice.client.olm, new, "$new").body == "new"
            await alice.close()
            await alice.client.close()
            alice = open_session(tmp_path / "alice", client())
            assert clear_message(alice.client.olm).body == "old"
            assert clear_message(alice.client.olm, new, "$new").body == "new"
        finally:
            stopped.set()
            await alice.close()
            await alice.client.close()
            await asyncio.gather(runner, return_exceptions=True)
            await bob_sync.close()
            await sender.close()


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
