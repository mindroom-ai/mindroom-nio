"""Use real accounts and the durable test homeserver for invite-time history."""

import asyncio
import json
from collections import defaultdict
from contextlib import asynccontextmanager, suppress
from copy import deepcopy
from dataclasses import replace
from uuid import UUID

import pytest
import pytest_asyncio
from aiohttp import ServerDisconnectedError, web
from unpaddedbase64 import decode_base64, encode_base64

from nio import (
    AsyncClient,
    Event,
    JoinResponse,
    RoomInviteError,
    RoomInviteResponse,
    RoomSendResponse,
)
from nio.crypto import OlmDevice, encrypt_attachment
from nio.crypto.cross_signing import CrossSigningIdentity, cross_signing_sidecar_path
from nio.durable import RecordKind
from nio.durable.codec import restore_event
from nio.durable.room_history import BUNDLE_AGE, make_bundle
from nio.exceptions import EncryptionError, OlmUnverifiedDeviceError

from .client_test import ROOM, USER, held_commit, open_session, response
from .history_test import visibility
from .missed_room_key_test import PEER, recipient
from .recipient_send_test import ENCRYPTION
from .recovery_test import member
from .runner_test import drain_sync, homeserver
from .sliding_test import settings, settle, window

BOB = "@bob:example.org"
ALGORITHM = "m.megolm.v1.aes-sha2"


class HistoryServer:
    def __init__(self):
        self.keys = {}
        self.inbox = defaultdict(list)
        self.media = []
        self.events = []
        self.failure = None
        self.stop = asyncio.Event()
        self.sync_reply = None
        self.bundle_started = asyncio.Event()
        self.bundle_paths = []
        self.release_bundle = asyncio.Event()
        self.upload = asyncio.Event()
        self.release_upload = asyncio.Event()
        self.download = asyncio.Event()
        self.release_download = asyncio.Event()
        self.query_answer = None
        self.claim_answer = None
        self.invites = []
        self.joined = {USER: {}}
        self.invite_started = asyncio.Event()
        self.release_invite = asyncio.Event()
        self.join_started = asyncio.Event()
        self.release_join = asyncio.Event()

    def register(self, session):
        client = session.client
        user = client.user_id
        identity = CrossSigningIdentity.generate(user)
        with session._store.transaction():
            keys = client.olm.share_keys()
            client.olm.account.shared = True
            client.olm.save_account()
        identity.uploaded = True
        identity.signed_devices.append(client.device_id)
        identity.save(cross_signing_sidecar_path(client.store_path, user))
        device = keys["device_keys"]
        device["signatures"][user].update(
            identity.signed_device_payload(device)["signatures"][user]
        )
        self.keys[user] = (keys, identity)

    async def sync(self, request):
        if self.sync_reply is not None:
            reply, self.sync_reply = self.sync_reply, None
            return web.Response(body=reply)
        await self.stop.wait()
        return web.json_response({"next_batch": "unused"})

    async def query(self, request):
        users = (await request.json())["device_keys"]
        self.events.append("query")
        if self.query_answer is not None:
            return self.query_answer(users)
        device_keys = {
            user: {
                self.keys[user][0]["device_keys"]["device_id"]: self.keys[user][0][
                    "device_keys"
                ]
            }
            for user in users
            if user in self.keys
        }
        return web.json_response(
            {
                "device_keys": device_keys,
                "master_keys": {
                    user: self.keys[user][1].master_key_payload()
                    for user in device_keys
                },
                "self_signing_keys": {
                    user: self.keys[user][1].self_signing_key_payload()
                    for user in device_keys
                },
            }
        )

    async def claim(self, request):
        wanted = (await request.json())["one_time_keys"]
        self.events.append("claim")
        if self.claim_answer is not None:
            return self.claim_answer(wanted)
        return web.json_response(
            {
                "one_time_keys": {
                    user: {
                        device: dict(
                            [next(iter(self.keys[user][0]["one_time_keys"].items()))]
                        )
                        for device in devices
                    }
                    for user, devices in wanted.items()
                }
            }
        )

    async def invited_members(self, request):
        self.events.append("invited members")
        return web.json_response({"chunk": self.invites})

    async def http(self, request):
        if request.path.endswith("/upload"):
            self.events.append("upload")
            assert request.content_type == "application/octet-stream"
            self.upload.set()
            if self.failure == "hold upload":
                await self.release_upload.wait()
            if self.failure == "upload":
                return web.json_response({"errcode": "M_FORBIDDEN"}, status=403)
            self.media.append(await request.read())
            return web.json_response(
                {"content_uri": f"mxc://example.org/{len(self.media)}"}
            )
        if "/download/" in request.path:
            self.events.append("download")
            self.download.set()
            if self.failure == "hold download":
                await self.release_download.wait()
            if self.failure == "not found":
                return web.json_response({"errcode": "M_NOT_FOUND"}, status=404)
            if self.failure == "unavailable":
                return web.json_response({}, status=503, headers={"Retry-After": "0"})
            return web.Response(body=self.media[int(request.path.split("/")[-1]) - 1])
        if "/sendToDevice/" in request.path:
            self.events.append("bundle")
            self.bundle_paths.append(request.path)
            self.bundle_started.set()
            if self.failure == "hold bundle":
                await self.release_bundle.wait()
                return web.json_response({})
            if self.failure == "bundle":
                return web.json_response({"errcode": "M_FORBIDDEN"}, status=403)
            if self.failure == "bundle retry":
                return web.json_response({}, status=503, headers={"Retry-After": "0"})
            if self.failure == "bundle extra response":
                return web.json_response({"unexpected": True})
            messages = (await request.json())["messages"]
            for user, devices in messages.items():
                self.inbox[user].extend(
                    {"type": "m.room.encrypted", "sender": USER, "content": value}
                    for value in devices.values()
                )
            return web.json_response({})
        if "/send/m.room.encrypted/" in request.path:
            self.events.append("send")
            return web.json_response({"event_id": "$sent"})
        if request.path.endswith("/invite"):
            self.events.append("invite")
            self.invite = await request.json()
            self.invite_started.set()
            if self.failure == "hold invite":
                await self.release_invite.wait()
            if self.failure == "disconnect invite":
                request.transport.close()
            if self.failure == "invite":
                return web.json_response({"errcode": "M_FORBIDDEN"}, status=403)
            if self.failure == "invite empty error":
                return web.Response(status=403)
            if self.failure == "invite html error":
                return web.Response(
                    status=502, text="<h1>Error</h1>", content_type="text/html"
                )
            return web.json_response({})
        if "/join/" in request.path:
            self.events.append("join")
            self.join_started.set()
            if self.failure == "hold join":
                await self.release_join.wait()
            if self.failure == "join":
                return web.json_response(
                    {"errcode": "M_FORBIDDEN", "error": "Denied", "room_id": ROOM},
                    status=403,
                )
            return web.json_response({"room_id": ROOM})
        if request.path.endswith("/joined_members"):
            return web.json_response({"joined": self.joined})
        raise AssertionError(request.path)


@pytest_asyncio.fixture
async def rig(tmp_path, request):
    server = HistoryServer()
    async with homeserver(
        server.sync,
        query=server.query,
        claim=server.claim,
        membership=server.http,
        invites=server.invited_members,
    ) as (url, _):
        sessions = []

        def open_client(user, config=None):
            device = "ALICE" if user == USER else "BOB"
            client = AsyncClient(url, user, device)
            client.restore_login(user, device, "test-token")
            session = open_session(tmp_path / device, client, config=config)
            sessions.append(session)
            return session

        config = getattr(request, "param", None)
        alice_config, bob_config = (
            config if isinstance(config, tuple) else (config, None)
        )
        alice, bob = open_client(USER, alice_config), open_client(BOB, bob_config)
        for session in (alice, bob):
            server.register(session)
        try:
            yield server, alice, bob, open_client
        finally:
            server.stop.set()
            server.release_download.set()
            server.release_upload.set()
            server.release_bundle.set()
            server.release_invite.set()
            server.release_join.set()
            for session in reversed(sessions):
                await session.close()
                await session.client.close()


async def joined_state(session, token, state, room_id=ROOM):
    payload = json.loads(response(token=token, messages=0))
    room = payload["rooms"]["join"].pop(ROOM)
    room["state"]["events"].extend(state)
    payload["rooms"]["join"][room_id] = room
    await session._accept_response(json.dumps(payload).encode())
    await settle(session)


async def receive(session, token, events=(), *, invite=False, inviter=USER):
    payload = {"next_batch": token, "to_device": {"events": list(events)}}
    if invite:
        event = member("$invite", "invite", BOB)
        event["sender"] = inviter
        payload["rooms"] = {"invite": {ROOM: {"invite_state": {"events": [event]}}}}
    await session._accept_response(json.dumps(payload).encode())
    records = await settle(session)
    # This fixture injects the poll response without returning to the runner.
    session._history.wake.set()
    return records


def new_history(session, count):
    olm = session.client.olm
    with session._store.transaction():
        for _ in range(count):
            olm.create_outbound_group_session(ROOM, shared_history=True)
        olm.outbound_group_sessions[ROOM].mark_as_shared()
    return olm.group_encrypt(
        ROOM,
        {"type": "m.room.message", "content": {"msgtype": "m.text", "body": "old"}},
    )


def decrypt(session, content, *, event_id="$old"):
    event = Event.parse_event(
        {
            "type": "m.room.encrypted",
            "sender": USER,
            "event_id": event_id,
            "origin_server_ts": 5,
            "content": content,
        }
    )
    return session.client.olm.decrypt_megolm_event(event, ROOM)


async def accept(session):
    return await session.change_membership(
        operation_id=UUID(int=2),
        room_id=ROOM,
        previous_membership=None,
        previous_epoch=0,
        current_membership="join",
    )


@asynccontextmanager
async def running(session):
    runner = asyncio.create_task(session.run())
    try:
        # Let run register before the body can finish without suspending.
        await asyncio.sleep(0)
        yield
    finally:
        await session.close()
        with suppress(asyncio.CancelledError):
            await runner


async def send_history(server, alice, bob, count=1):
    await joined_state(alice, "shared", [ENCRYPTION])
    old = new_history(alice, count)
    await alice.client.room_invite(ROOM, BOB)
    await receive(bob, "notice", server.inbox.pop(BOB), invite=True)
    return old


async def history_batch(session):
    async with asyncio.timeout(8):
        while True:
            await session.wait_for_work()
            batch = await session.next_batch()
            if any(record.kind == RecordKind.ROOM_HISTORY for record in batch.records):
                return batch
            await session.ack(batch)


def sender_offline(server):
    identity = server.keys[USER][1]
    server.query_answer = lambda _: web.json_response(
        {
            "device_keys": {USER: {}},
            "master_keys": {USER: identity.master_key_payload()},
            "self_signing_keys": {USER: identity.self_signing_key_payload()},
        }
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [1, 129])
async def test_invite_sends_history_between_durable_clients(rig, count):
    server, alice, bob, _ = rig
    await joined_state(alice, "shared", [ENCRYPTION, visibility("shared")])
    old = new_history(alice, count)
    result = await alice.client.room_invite(ROOM, BOB, reason="Welcome")
    assert isinstance(result, RoomInviteResponse)
    assert server.invite == {"user_id": BOB, "reason": "Welcome"}
    assert server.events == ["query", "upload", "claim", "bundle", "invite"]
    await receive(bob, "notice", server.inbox.pop(BOB), invite=True)
    assert await accept(bob)
    # A logged-out sender's notice must carry both signatures itself.
    sender_offline(server)
    async with running(bob):
        batch = await history_batch(bob)
        assert batch.records[0].source == {"sender": USER}
        assert len(list(bob.client.olm.inbound_group_store)) == count
        event = decrypt(bob, old)
        assert (
            event.body == "old" and not event.verified and event.key_shared_by == USER
        )
        await bob.ack(batch)
        await bob.wait_for_room_history(ROOM)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "condition",
    [
        "unencrypted",
        "not signed",
        "unsigned recipient",
        "upload",
        "invite",
        "invite empty error",
        "invite html error",
    ],
)
async def test_invite_falls_back_and_only_refusal_rotates(rig, condition):
    server, alice, _, _ = rig
    state = [visibility("shared")]
    if condition != "unencrypted":
        state.append(ENCRYPTION)
    if condition == "not signed":
        cross_signing_sidecar_path(alice.client.store_path, USER).unlink()
    if condition == "unsigned recipient":
        keys, identity = server.keys[BOB]
        signatures = keys["device_keys"]["signatures"][BOB]
        del signatures[f"ed25519:{identity.self_signing_public_key}"]
    server.failure = condition
    await joined_state(alice, "shared", state)
    new_history(alice, 1)
    old_group = alice.client.olm.outbound_group_sessions[ROOM]
    result = await alice.client.room_invite(ROOM, BOB)
    assert server.events[-1] == "invite"
    if condition == "invite":
        assert isinstance(result, RoomInviteError)
    elif condition.startswith("invite "):
        assert isinstance(result, RoomInviteResponse)
    if condition.startswith("invite"):
        assert (
            server.inbox[BOB] and ROOM not in alice.client.olm.outbound_group_sessions
        )
    else:
        assert isinstance(result, RoomInviteResponse)
        assert not server.inbox[BOB]
        assert alice.client.olm.outbound_group_sessions[ROOM] is old_group
    if condition in ("unencrypted", "not signed"):
        assert server.events == ["invite"]
    elif condition == "unsigned recipient":
        assert server.events == ["query", "invite"]
    elif condition == "upload":
        assert server.events == ["query", "upload", "invite"]
    assert alice._crypto._pending() is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "visibility_value", ["shared", "world_readable", "invited", "joined"]
)
async def test_messages_while_invited_and_rotation_on_decline(rig, visibility_value):
    server, alice, bob, _ = rig
    state = [ENCRYPTION, visibility(visibility_value), member("$invite", "invite", BOB)]
    await joined_state(alice, "invited", state)
    content = {"msgtype": "m.text", "body": "before join"}
    if visibility_value != "joined":
        with pytest.raises(OlmUnverifiedDeviceError):
            await alice.client.room_encrypt(ROOM, "m.room.message", content)
        assert not server.inbox[BOB]
        encrypted = await alice.client.room_encrypt(
            ROOM, "m.room.message", content, ignore_unverified_devices=True
        )
    else:
        encrypted = await alice.client.room_encrypt(ROOM, "m.room.message", content)
    assert bool(server.inbox[BOB]) == (visibility_value != "joined")
    await receive(bob, "invite", server.inbox[BOB], invite=True)
    if visibility_value != "joined":
        assert decrypt(bob, encrypted).body == "before join"
    else:
        with pytest.raises(EncryptionError):
            decrypt(bob, encrypted)
    await joined_state(alice, "declined", [member("$decline", "leave", BOB)])
    assert ROOM not in alice.client.olm.outbound_group_sessions
    replacement = await alice.client.room_encrypt(
        ROOM,
        "m.room.message",
        {"msgtype": "m.text", "body": "after decline"},
        ignore_unverified_devices=True,
    )
    assert encrypted["session_id"] != replacement["session_id"]


@pytest.mark.asyncio
async def test_pending_invitee_device_discovered_during_claim_gets_room_key(tmp_path):
    async with recipient(tmp_path, members_synced=True) as peer:
        room = peer.client.rooms[ROOM]
        room.remove_member(PEER)
        room.add_member(PEER, None, None, invited=True)

        async def add_device():
            if len(peer.claims) == 1:
                peer.advertised.add("SECOND")
                await peer.changed()
                tasks.create_task(peer.session._outbound.maintain())
                await asyncio.sleep(0)

        peer.before_claim = add_device
        async with asyncio.TaskGroup() as tasks:
            await peer.emit()

        await peer.assert_delivery("FIRST", "SECOND")
        assert peer.claims == [{"FIRST"}, {"SECOND"}]


@pytest.mark.asyncio
async def test_visibility_transition_withholds_unmarked_sessions(rig):
    _, alice, _, _ = rig
    sessions = []
    for token, value in enumerate(("joined", "shared", "joined")):
        await joined_state(alice, str(token), [ENCRYPTION, visibility(value)])
        await alice.client.share_group_session(ROOM)
        session = list(alice.client.olm.inbound_group_store)[-1]
        assert session.shared_history is (value == "shared")
        sessions.append(session)
    body = make_bundle(sessions, "ALICE")
    assert [entry["session_id"] for entry in body["room_keys"]] == [sessions[1].id]
    assert [entry["session_id"] for entry in body["withheld"]] == [
        sessions[0].id,
        sessions[2].id,
    ]
    assert all(
        entry["code"] == "m.history_not_shared" and "session_key" not in entry
        for entry in body["withheld"]
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        "not found",
        "unavailable",
        "broken query",
        "missing inviter",
        "no chain",
        "different inviter",
    ],
)
async def test_history_wait_distinguishes_transient_definite_and_ignored(rig, failure):
    server, alice, bob, _ = rig
    await joined_state(alice, "shared", [ENCRYPTION])
    new_history(alice, 1)
    await alice.client.room_invite(ROOM, BOB)
    await receive(
        bob,
        "notice",
        server.inbox.pop(BOB),
        invite=True,
        inviter="@carol:example.org" if failure == "different inviter" else USER,
    )
    assert await accept(bob)
    server.failure = failure
    if failure == "broken query":
        server.query_answer = lambda _: web.Response(body=b"{")
    elif failure == "missing inviter":
        server.query_answer = lambda _: web.json_response(
            {"failures": {"example.org": {}}}
        )
    elif failure == "no chain":
        server.query_answer = lambda _: web.json_response({"device_keys": {USER: {}}})
    async with running(bob):
        await asyncio.wait_for(bob.wait_for_room_history(ROOM), 5)
        assert not bob.poisoned and not bob._history.pending
        if failure in ("unavailable", "broken query", "missing inviter"):
            assert bob._history.due(ROOM) and bob._history.retry
            server.failure = None
            server.query_answer = None
            await bob.ack(await history_batch(bob))
            assert not bob._history.due(ROOM)
        elif failure == "different inviter":
            assert bob._history.bundles and "download" not in server.events
        else:
            assert not bob._history.bundles and not bob._history.retry


@pytest.mark.asyncio
async def test_quiesce_owns_history_import_until_restart(rig, monkeypatch):
    server, alice, bob, reopen = rig
    old = await send_history(server, alice, bob)
    server.failure = "hold download"
    cancelling, release = asyncio.Event(), asyncio.Event()
    starts = 0
    original = bob._history.run

    async def observe_importer():
        nonlocal starts
        starts += 1
        try:
            await original()
        except asyncio.CancelledError:
            cancelling.set()
            await release.wait()
            raise

    monkeypatch.setattr(bob._history, "run", observe_importer)
    runner = asyncio.create_task(bob.run())
    stopping = None
    try:
        async with asyncio.timeout(5):
            await bob.client.join(ROOM)
            await server.download.wait()
            stopping = asyncio.create_task(bob.quiesce())
            await cancelling.wait()
            await bob.client.join(ROOM)
            await asyncio.sleep(0)
            assert starts == 1
    finally:
        release.set()
        server.release_download.set()
        if stopping is not None:
            await stopping
        await bob.close()
        await asyncio.gather(runner, return_exceptions=True)

    bob = reopen(BOB)
    async with running(bob):
        await bob.ack(await history_batch(bob))
        assert decrypt(bob, old).body == "old"
        assert server.events.count("download") == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["full-queue", "tiny-limit", "close"])
async def test_history_notice_waits_for_pending_queue_space(
    rig, monkeypatch, caplog, outcome
):
    server, alice, bob, _ = rig
    backlog = outcome != "tiny-limit"
    old = await send_history(server, alice, bob)
    await bob.client.join(ROOM)
    if backlog:
        await bob._accept_response(response(token="pending", messages=1))
        pending = await bob.next_batch()
        assert pending is not None
    bound = bob._store.pending_bytes if backlog else 1
    assert bound > 0
    bob.config = replace(bob.config, max_pending_bytes=bound)
    ready, runner_waiting = asyncio.Event(), asyncio.Event()
    importer = None
    original_import = bob._history.import_bundle
    original_wait = bob._changed.wait

    async def observe_import(*args):
        nonlocal importer
        importer = asyncio.current_task()
        await original_import(*args)
        ready.set()

    async def observe_wait():
        if asyncio.current_task() is importer:
            ready.set()
        elif outcome == "close":
            # Exercise close waking the importer before it wakes the sync runner.
            await ready.wait()
            runner_waiting.set()
        await original_wait()

    monkeypatch.setattr(bob._history, "import_bundle", observe_import)
    monkeypatch.setattr(bob._changed, "wait", observe_wait)
    async with running(bob):
        await asyncio.wait_for(ready.wait(), 5)
        assert decrypt(bob, old).body == "old"
        if backlog:
            assert bob._store.pending_bytes == bound
            assert not bob._history.pending
            if outcome == "close":
                await asyncio.wait_for(runner_waiting.wait(), 5)
                await bob.close()
                assert "Room history task failed" not in caplog.text
                return
            await bob.ack(pending)
        await bob.ack(await history_batch(bob))
        assert not bob.poisoned


@pytest.mark.asyncio
@pytest.mark.parametrize("age", [2 * 86_400, BUNDLE_AGE + 1])
async def test_old_bundle_can_outlive_unaccepted_invite(rig, age):
    server, alice, bob, _ = rig
    await send_history(server, alice, bob)
    (bundle,) = bob._history.bundles.values()
    bundle["received_at"] -= age
    assert await accept(bob)
    assert bool(bob._history.due(ROOM)) == (age < BUNDLE_AGE)


@pytest.mark.asyncio
@pytest.mark.parametrize("checkpoint", ["http join", "before import", "second chunk"])
async def test_history_survives_join_and_chunk_interruptions(
    rig, monkeypatch, checkpoint
):
    server, alice, bob, reopen = rig
    count = 129 if checkpoint == "second chunk" else 1
    old = await send_history(server, alice, bob, count)
    hit = asyncio.Event()
    original = bob._store.async_transaction
    chunks = 0

    @asynccontextmanager
    async def at_checkpoint(*, phase, **kwargs):
        nonlocal chunks
        if phase == "history_keys":
            chunks += 1
        if (
            checkpoint == "http join"
            and phase == "local_membership"
            and "join" in server.events
        ) or (checkpoint == "second chunk" and phase == "history_keys" and chunks == 2):
            hit.set()
            await asyncio.Future()
        async with original(phase=phase, **kwargs):
            yield

    monkeypatch.setattr(bob._store, "async_transaction", at_checkpoint)
    if checkpoint == "http join":
        join = asyncio.create_task(accept(bob))
        await asyncio.wait_for(hit.wait(), 5)
        join.cancel()
        with pytest.raises(asyncio.CancelledError):
            await join
        assert bob._read_local_intent()["inviter"] == USER
    else:
        assert await accept(bob)
        if checkpoint == "second chunk":
            runner = asyncio.create_task(bob.run())
            await asyncio.wait_for(hit.wait(), 7)
            await bob.close()
            await asyncio.gather(runner, return_exceptions=True)
    await bob.close()
    bob = reopen(BOB)
    assert len(list(bob.client.olm.inbound_group_store)) == (
        128 if checkpoint == "second chunk" else 0
    )
    async with running(bob):
        await bob.ack(await history_batch(bob))
        assert len(list(bob.client.olm.inbound_group_store)) == count
        assert decrypt(bob, old).body == "old"
        assert server.events.count("join") == (2 if checkpoint == "http join" else 1)


@pytest.mark.asyncio
async def test_newer_bundle_survives_older_import(rig):
    server, alice, bob, _ = rig
    old = await send_history(server, alice, bob)
    assert await accept(bob)
    await settle(bob)
    server.failure = "hold download"
    async with running(bob):
        await asyncio.wait_for(server.download.wait(), 5)
        new = new_history(alice, 1)
        await alice.client.room_invite(ROOM, BOB)
        await receive(bob, "notice-2", server.inbox.pop(BOB))
        waiter = asyncio.create_task(bob.wait_for_room_history(ROOM))
        assert not waiter.done()
        server.release_download.set()
        before = await history_batch(bob)
        assert not waiter.done()
        await bob.ack(before)
        after = await history_batch(bob)
        assert before.sequence < after.sequence
        await bob.ack(after)
        await asyncio.wait_for(waiter, 2)
        assert server.events.count("download") == 2
        assert (
            decrypt(bob, old).body == decrypt(bob, new, event_id="$new").body == "old"
        )


def make_notice(server, alice, bob):
    olm = alice.client.olm
    device = OlmDevice(BOB, "BOB", bob.client.olm.account.identity_keys)
    one_time_key = next(iter(server.keys[BOB][0]["one_time_keys"].values()))["key"]
    session = olm.create_session(one_time_key, device.curve25519)
    sender_keys = server.keys[USER][0]["device_keys"]

    def notice(content, change=None):
        payload = {
            "type": "m.room_key_bundle",
            "sender": USER,
            "sender_device": "ALICE",
            "keys": {"ed25519": olm.account.identity_keys["ed25519"]},
            "recipient": BOB,
            "recipient_keys": {"ed25519": device.ed25519},
            "sender_device_keys": deepcopy(sender_keys),
            "content": content,
        }
        message = session.encrypt(
            json.dumps(payload if change is None else change(payload))
        )
        kind, body = message.to_parts()
        return {
            "sender": USER,
            "type": "m.room.encrypted",
            "content": {
                "algorithm": "m.olm.v1.curve25519-aes-sha2",
                "sender_key": olm.account.identity_keys["curve25519"],
                "ciphertext": {
                    device.curve25519: {"type": kind, "body": encode_base64(body)}
                },
            },
        }

    return notice


def upload_fixture(server, body):
    ciphertext, file = encrypt_attachment(json.dumps(body).encode())
    server.media.append(ciphertext)
    file["url"] = f"mxc://example.org/{len(server.media)}"
    return {"room_id": ROOM, "file": file}


def exported(session):
    return {
        "room_id": session.room_id,
        "algorithm": ALGORITHM,
        "sender_key": session.sender_key,
        "session_id": session.id,
        "session_key": session.export_session(session.first_known_index),
        "sender_claimed_keys": {"ed25519": session.ed25519},
    }


def change_at(tree, path, value):
    if not path:
        return value
    target = tree
    for field in path[:-1]:
        target = target[field]
    target[path[-1]] = value
    return tree


@pytest.mark.asyncio
@pytest.mark.parametrize("after_join", [None, ROOM, "#room:example.org"])
async def test_import_history_from_inviter_and_replace_with_later_direct_key(
    rig, after_join
):
    server, alice, bob, reopen = rig
    old = new_history(alice, 1)
    olm = alice.client.olm
    group = olm.outbound_group_sessions[ROOM]
    sender_key = olm.account.identity_keys["curve25519"]
    inbound = olm.inbound_group_store.get(ROOM, sender_key, group.id)
    notice = make_notice(server, alice, bob)
    bundle = notice(upload_fixture(server, {"room_keys": [exported(inbound)]}))

    if after_join:
        await receive(bob, "invite", invite=True)
        assert isinstance(await bob.client.join(after_join), JoinResponse)
    records = await receive(bob, "notice", [bundle], invite=not after_join)
    record = next(record for record in records if record.codec == "room_key_bundle")
    assert restore_event(record).room_id == ROOM
    assert "file" not in json.dumps(record.clear)
    sender_offline(server)
    if not after_join:
        assert not bob._history.due(ROOM)
        server.sync_reply = b'{"next_batch":"before-join"}'
    async with running(bob):
        if not after_join:
            await drain_sync(bob)
            assert bob.cursor == "before-join" and not server.events
            assert await accept(bob)
        batch = await history_batch(bob)
        assert batch.records[0].source == {"sender": USER}
        event = decrypt(bob, old)
        assert (
            event.body == "old" and event.key_shared_by == USER and not event.verified
        )

    bob = reopen(BOB)
    assert await bob.next_batch() == batch
    await bob.ack(batch)
    await bob.wait_for_room_history(ROOM)

    def direct_payload(payload):
        payload["type"] = "m.room_key"
        del payload["sender_device_keys"]
        return payload

    key = notice(
        {
            "room_id": ROOM,
            "algorithm": ALGORITHM,
            "session_id": group.id,
            "session_key": group.session_key,
            "m.shared_history": True,
        },
        direct_payload,
    )
    await receive(bob, "direct", [key])
    assert decrypt(bob, old).key_shared_by is None
    new = olm.group_encrypt(
        ROOM,
        {"type": "m.room.message", "content": {"msgtype": "m.text", "body": "new"}},
    )
    assert decrypt(bob, new, event_id="$new").body == "new"
    await bob.close()
    bob = reopen(BOB)
    assert decrypt(bob, old).body == "old"
    assert decrypt(bob, new, event_id="$new").body == "new"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "layer,path",
    [
        ("olm", ()),
        ("olm", ("sender",)),
        ("olm", ("sender_device",)),
        ("olm", ("type",)),
        ("olm", ("keys",)),
        ("olm", ("keys", "ed25519")),
        ("olm", ("recipient",)),
        ("olm", ("recipient_keys",)),
        ("olm", ("recipient_keys", "ed25519")),
        ("olm", ("sender_device_keys",)),
        ("olm", ("sender_device_keys", "user_id")),
        ("olm", ("sender_device_keys", "device_id")),
        ("olm", ("sender_device_keys", "keys")),
        ("olm", ("sender_device_keys", "keys", "ed25519:ALICE")),
        ("olm", ("sender_device_keys", "keys", "curve25519:ALICE")),
        ("olm", ("sender_device_keys", "signatures")),
        ("olm", ("sender_device_keys", "signatures", USER)),
        ("olm", ("sender_device_keys", "signatures", USER, "ed25519:ALICE")),
        ("olm", ("content",)),
        ("olm", ("content", "room_id")),
        ("olm", ("content", "file")),
        ("olm", ("content", "file", "url")),
        ("olm", ("content", "file", "iv")),
        ("olm", ("content", "file", "key")),
        ("olm", ("content", "file", "key", "k")),
        ("olm", ("content", "file", "hashes")),
        ("olm", ("content", "file", "hashes", "sha256")),
        ("attachment", ()),
        ("attachment", ("room_keys",)),
        ("attachment", ("withheld",)),
        ("key", ()),
        ("key", ("sender_key",)),
        ("key", ("session_id",)),
        ("key", ("room_id",)),
        ("key", ("algorithm",)),
        ("key", ("session_key",)),
        ("key", ("sender_claimed_keys",)),
        ("key", ("sender_claimed_keys", "ed25519")),
    ],
)
async def test_hostile_bundle_fields_do_not_poison_sync(rig, layer, path):
    server, alice, bob, _ = rig
    old = new_history(alice, 1)
    entry = exported(next(iter(alice.client.olm.inbound_group_store)))
    root = {"room_keys": [entry], "withheld": []}
    content = upload_fixture(server, root)
    notice = make_notice(server, alice, bob)
    await receive(bob, "invite", invite=True)
    assert await accept(bob)
    await settle(bob)
    baseline = {
        "sender": USER,
        "sender_device": "ALICE",
        "type": "m.room_key_bundle",
        "keys": {"ed25519": "example"},
        "recipient": BOB,
        "recipient_keys": {"ed25519": "example"},
        "sender_device_keys": server.keys[USER][0]["device_keys"],
        "content": content,
    }
    value = {"olm": baseline, "attachment": root, "key": entry}[layer]
    for field in path:
        value = value[field]
    wrong_types = [
        bad for bad in (None, False, 7, "wrong", [], {}) if type(bad) is not type(value)
    ]
    if layer == "olm":
        events = [
            notice(deepcopy(content), lambda payload: change_at(payload, path, bad))
            for bad in wrong_types
        ]
        await receive(bob, "malformed", events)
        assert not bob._history.bundles
    async with running(bob):
        if layer != "olm":
            for index, bad in enumerate(wrong_types):
                candidate = deepcopy(root if layer == "attachment" else entry)
                changed = change_at(candidate, path, bad)
                if not path:
                    candidate = changed
                if layer == "key":
                    candidate = {"room_keys": [candidate]}
                await receive(
                    bob,
                    f"malformed-{index}",
                    [notice(upload_fixture(server, candidate))],
                )
                await asyncio.wait_for(bob.wait_for_room_history(ROOM), 4)
                assert not bob._history.bundles
        assert not list(bob.client.olm.inbound_group_store) and not bob.poisoned
        await receive(bob, "valid", [notice(content)])
        await bob.ack(await history_batch(bob))
        assert decrypt(bob, old).body == "old" and not bob.poisoned


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "problem",
    [
        "no device",
        "device signature",
        "self-signing signature",
        "master signature",
        "two keys",
        "wrong room",
        "wrong id",
        "wrong hash",
    ],
)
async def test_history_rejects_bad_origin_and_attachment(rig, problem):
    server, alice, bob, _ = rig
    old = new_history(alice, 1)
    entry = exported(next(iter(alice.client.olm.inbound_group_store)))
    notice = make_notice(server, alice, bob)
    identity = server.keys[USER][1]
    master, signing = identity.master_key_payload(), identity.self_signing_key_payload()
    server.query_answer = lambda _: web.json_response(
        {
            "device_keys": {USER: {}},
            "master_keys": {USER: master},
            "self_signing_keys": {USER: signing},
        }
    )
    await receive(bob, "invite", invite=True)
    assert await accept(bob)
    await settle(bob)
    if problem == "wrong room":
        entry["room_id"] = "!other:example.org"
    if problem == "wrong id":
        entry["session_id"] = "different"
    if problem == "master signature":
        signing["signatures"][USER].clear()
    if problem == "two keys":
        signing["keys"].update(master["keys"])
    content = upload_fixture(server, {"room_keys": [entry]})
    if problem == "wrong hash":
        content["file"]["hashes"]["sha256"] = encode_base64(bytes(32))

    def break_device(payload):
        if problem == "no device":
            del payload["sender_device_keys"]
        if problem in ("device signature", "self-signing signature"):
            key = (
                "ALICE"
                if problem == "device signature"
                else identity.self_signing_public_key
            )
            del payload["sender_device_keys"]["signatures"][USER][f"ed25519:{key}"]
        return payload

    await receive(bob, "bad", [notice(content, break_device)])
    async with running(bob):
        await asyncio.wait_for(bob.wait_for_room_history(ROOM), 5)
        assert not bob._history.bundles and not bob.poisoned
        assert not list(bob.client.olm.inbound_group_store)
        master, signing = (
            identity.master_key_payload(),
            identity.self_signing_key_payload(),
        )
        valid = upload_fixture(
            server,
            {"room_keys": [exported(next(iter(alice.client.olm.inbound_group_store)))]},
        )
        del valid["file"]["key"]["ext"], valid["file"]["key"]["key_ops"]
        await receive(bob, "good", [notice(valid)])
        await bob.ack(await history_batch(bob))
        assert decrypt(bob, old).body == "old"


@pytest.mark.asyncio
@pytest.mark.parametrize("direct_first", [True, False])
async def test_direct_ratchet_wins_over_disconnected_bundle(rig, direct_first):
    server, alice, bob, reopen = rig
    olm = alice.client.olm
    olm.create_outbound_group_session(ROOM, shared_history=True)
    group = olm.outbound_group_sessions[ROOM]
    direct_session_key = group.session_key
    group.mark_as_shared()
    old = olm.group_encrypt(
        ROOM,
        {"type": "m.room.message", "content": {"msgtype": "m.text", "body": "old"}},
    )
    inbound = next(iter(olm.inbound_group_store))
    entry = exported(inbound)
    # A synthetic export with inconsistent index metadata is not connected.
    raw = decode_base64(entry["session_key"])
    entry["session_key"] = encode_base64(raw[:1] + (1).to_bytes(4, "big") + raw[5:])
    notice = make_notice(server, alice, bob)
    device = OlmDevice(BOB, "BOB", bob.client.olm.account.identity_keys)

    def direct_key():
        return {
            "sender": USER,
            "type": "m.room.encrypted",
            "content": olm._olm_encrypt(
                olm.session_store.get(device.curve25519),
                device,
                "m.room_key",
                {
                    "algorithm": ALGORITHM,
                    "room_id": ROOM,
                    "session_id": group.id,
                    "session_key": direct_session_key,
                },
            ),
        }

    await receive(bob, "invite", invite=True)
    assert await accept(bob)
    if direct_first:
        await receive(bob, "direct", [direct_key()])
    await receive(bob, "bad", [notice(upload_fixture(server, {"room_keys": [entry]}))])
    async with running(bob):
        if direct_first:
            await asyncio.wait_for(bob.wait_for_room_history(ROOM), 4)
        else:
            await bob.ack(await history_batch(bob))
            await receive(bob, "direct", [direct_key()])
        new = olm.group_encrypt(
            ROOM,
            {"type": "m.room.message", "content": {"msgtype": "m.text", "body": "new"}},
        )
        assert decrypt(bob, old).body == "old"
        assert decrypt(bob, new, event_id="$new").body == "new"
        assert next(iter(bob.client.olm.inbound_group_store)).shared_by is None
    bob = reopen(BOB)
    assert decrypt(bob, new, event_id="$new").body == "new"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure, attempts",
    [
        ("bundle", 1),
        ("bundle retry", 5),
        ("hold bundle", 1),
        ("bundle extra response", 1),
    ],
    ids=["refused", "retries-exhausted", "deadline", "extra-response"],
)
async def test_optional_invite_bundle_does_not_retain_a_request(
    rig, monkeypatch, failure, attempts
):
    server, alice, _, _ = rig
    await joined_state(alice, "shared", [ENCRYPTION])
    new_history(alice, 1)
    server.failure = failure
    if failure == "hold bundle":
        original_timeout = asyncio.timeout
        deadlines = []

        def capture_timeout(delay):
            deadline = original_timeout(delay)
            if delay == 60:
                deadlines.append(deadline)
            return deadline

        with monkeypatch.context() as patch:
            patch.setattr(asyncio, "timeout", capture_timeout)
            invite = asyncio.create_task(alice.client.room_invite(ROOM, BOB))
            try:
                await asyncio.wait_for(server.bundle_started.wait(), 5)
                await alice._make_durable()
                pending_at_send = alice._crypto._pending()
                (deadline,) = deadlines
                deadline.reschedule(asyncio.get_running_loop().time())
                result = await asyncio.wait_for(invite, 5)
                assert deadline.expired()
            finally:
                server.release_bundle.set()
        assert pending_at_send is None
    else:
        result = await alice.client.room_invite(ROOM, BOB)
    assert isinstance(result, RoomInviteResponse)
    assert server.events[-1] == "invite"
    assert alice._crypto._pending() is None
    await assert_sync_continues(server, alice)
    assert len(server.bundle_paths) == attempts
    assert len(set(server.bundle_paths)) == 1


@pytest.mark.asyncio
async def test_invite_upload_does_not_block_encrypted_send_to_another_room(rig):
    server, alice, _, _ = rig
    other_room = "!other:example.org"
    await joined_state(alice, "shared", [ENCRYPTION])
    await joined_state(alice, "other", [ENCRYPTION], room_id=other_room)
    new_history(alice, 1)
    server.failure = "hold upload"
    invite = asyncio.create_task(alice.client.room_invite(ROOM, BOB))
    try:
        await asyncio.wait_for(server.upload.wait(), 5)
        result = await asyncio.wait_for(
            alice.client.room_send(
                other_room,
                "m.room.message",
                {"msgtype": "m.text", "body": "not blocked"},
            ),
            4,
        )
        assert result.event_id == "$sent"
        assert not invite.done()
    finally:
        server.release_upload.set()
        assert isinstance(await invite, RoomInviteResponse)
    assert (
        server.events.index("upload")
        < server.events.index("send")
        < server.events.index("bundle")
    )


@pytest.mark.asyncio
async def test_invite_upload_rechecks_recipient_after_crypto_lock_reacquisition(rig):
    server, alice, _, _ = rig
    await joined_state(alice, "shared", [ENCRYPTION])
    new_history(alice, 1)
    server.failure = "hold upload"
    invite = asyncio.create_task(alice.client.room_invite(ROOM, BOB))
    try:
        await asyncio.wait_for(server.upload.wait(), 5)
        assert alice.client.blacklist_device(alice.client.device_store[BOB]["BOB"])
    finally:
        server.release_upload.set()
        assert isinstance(await invite, RoomInviteResponse)
    assert server.events == ["query", "upload", "invite"]


async def assert_sync_continues(server, session):
    server.sync_reply = response(token="after-invite", messages=0)
    async with running(session):
        await drain_sync(session)
        assert session.cursor == "after-invite"
        assert not session.poisoned and session._crypto._pending() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["invite", "send"])
@pytest.mark.parametrize(
    "problem",
    [
        "query",
        "non-object user",
        "non-object device",
        "empty",
        "missing key",
        "bad signature",
        "bad key",
        "bad curve",
        "null name",
        "surrogate name",
    ],
)
async def test_hostile_invitee_keys_do_not_break_send_or_restart(
    rig, operation, problem
):
    server, alice, bob, reopen = rig
    state = [ENCRYPTION, member("$invited", "invite", BOB)]
    await joined_state(alice, "shared", state)
    if operation == "invite":
        new_history(alice, 1)
    keys, identity = server.keys[BOB]
    device = deepcopy(keys["device_keys"])
    if problem == "bad curve":
        device.pop("signatures")
        device["keys"]["curve25519:BOB"] = "invalid"
        device["signatures"] = {BOB: {"ed25519:BOB": bob.client.olm.sign_json(device)}}
        device["signatures"][BOB].update(
            identity.signed_device_payload(device)["signatures"][BOB]
        )
    bad_names = {"null name": None, "surrogate name": "\ud800"}
    if problem in bad_names:
        device["unsigned"] = {"device_display_name": bad_names[problem]}
    if problem in ("query", "bad curve") or problem in bad_names:
        server.query_answer = lambda users: web.json_response(
            {
                "device_keys": {
                    user: (
                        {
                            "BOB": device,
                            "MALFORMED": [],
                            "WRONG": {"device_id": "WRONG"},
                        }
                        if user == BOB
                        else {}
                    )
                    for user in users
                }
                | {"@other:example.org": []},
                "master_keys": {BOB: identity.master_key_payload()},
                "self_signing_keys": {BOB: identity.self_signing_key_payload()},
            }
        )
    if problem != "query" and problem not in bad_names:
        otk = next(iter(keys["one_time_keys"].items()))
        key = {"key": "invalid"} if problem == "bad key" else {}
        key["signatures"] = {BOB: {"ed25519:BOB": bob.client.olm.sign_json(key)}}
        claims = {
            "non-object user": [],
            "non-object device": {"BOB": []},
            "empty": {"BOB": {}},
            "missing key": {"BOB": {otk[0]: key}},
            "bad signature": {
                "BOB": {otk[0]: {"key": otk[1]["key"], "signatures": []}}
            },
            "bad key": {"BOB": {otk[0]: key}},
            "bad curve": {"BOB": dict([otk])},
        }
        server.claim_answer = lambda _: web.json_response(
            {"one_time_keys": {BOB: claims[problem]}}
        )
    if operation == "invite":
        assert isinstance(await alice.client.room_invite(ROOM, BOB), RoomInviteResponse)
    else:
        result = await alice.client.room_send(
            ROOM,
            "m.room.message",
            {"msgtype": "m.text", "body": "still sending"},
            ignore_unverified_devices=True,
        )
        assert isinstance(result, RoomSendResponse)
    assert not alice.poisoned
    if problem in bad_names:
        expected = "�" if problem == "surrogate name" else ""
        assert alice.client.device_store[BOB]["BOB"].display_name == expected
    await alice.close()
    await assert_sync_continues(server, reopen(USER))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "route,status", [("query", 400), ("query", 403), ("claim", 403)]
)
async def test_invite_key_preparation_refusal_is_not_retained(rig, route, status):
    server, alice, _, reopen = rig
    await joined_state(alice, "shared", [ENCRYPTION])
    new_history(alice, 1)

    def refused(users):
        if BOB in users:
            return web.json_response({"errcode": "M_FORBIDDEN"}, status=status)
        return web.json_response({"device_keys": {user: {} for user in users}})

    setattr(server, f"{route}_answer", refused)
    assert isinstance(await alice.client.room_invite(ROOM, BOB), RoomInviteResponse)
    assert alice._crypto._pending() is None
    await alice.close()
    await assert_sync_continues(server, reopen(USER))


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["hold invite", "disconnect invite", "hold bundle"])
async def test_unknown_invite_outcome_invalidates_group(rig, outcome):
    server, alice, _, _ = rig
    await joined_state(alice, "shared", [ENCRYPTION])
    new_history(alice, 1)
    server.failure = outcome
    alice.client.config = replace(alice.client.config, max_timeouts=0)
    if outcome == "disconnect invite":
        with pytest.raises(ServerDisconnectedError):
            await alice.client.room_invite(ROOM, BOB)
    else:
        invite = asyncio.create_task(alice.client.room_invite(ROOM, BOB))
        started = (
            server.bundle_started if outcome == "hold bundle" else server.invite_started
        )
        await asyncio.wait_for(started.wait(), 5)
        invite.cancel()
        with pytest.raises(asyncio.CancelledError):
            await invite
    assert ROOM not in alice.client.olm.outbound_group_sessions
    assert alice._crypto._pending() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("initial", ["joined", "invited"])
async def test_visibility_change_rotates_when_recipients_differ(rig, initial):
    server, alice, _, _ = rig
    await joined_state(
        alice,
        "first",
        [ENCRYPTION, visibility(initial), member("$invited", "invite", BOB)],
    )
    content = {"msgtype": "m.text", "body": "message"}
    before = await alice.client.room_encrypt(
        ROOM, "m.room.message", content, ignore_unverified_devices=True
    )
    await joined_state(
        alice, "second", [visibility("joined" if initial == "invited" else "invited")]
    )
    assert ROOM not in alice.client.olm.outbound_group_sessions
    after = await alice.client.room_encrypt(
        ROOM, "m.room.message", content, ignore_unverified_devices=True
    )
    assert before["session_id"] != after["session_id"]
    assert len(server.inbox[BOB]) == 1


@pytest.mark.asyncio
async def test_changed_accepted_invite_does_not_discard_inflight_bundle(rig):
    server, alice, bob, _ = rig
    old = await send_history(server, alice, bob)
    server.failure = "hold download"
    async with running(bob):
        await bob.client.join(ROOM)
        await asyncio.wait_for(server.download.wait(), 5)
        await bob.client.join(ROOM)
        server.release_download.set()
        await bob.ack(await history_batch(bob))
        assert decrypt(bob, old).body == "old"
        assert server.events.count("download") == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("during_download", [False, True])
async def test_replacement_bundle_keeps_saved_progress_after_reopen(
    rig, monkeypatch, during_download
):
    server, alice, bob, reopen = rig
    old = await send_history(server, alice, bob)
    assert await accept(bob)
    await settle(bob)
    original = bob._store.async_transaction
    saved = asyncio.Event()

    @asynccontextmanager
    async def before_publish(*, phase, **kwargs):
        if phase == "history":
            saved.set()
            await asyncio.Future()
        async with original(phase=phase, **kwargs):
            yield

    monkeypatch.setattr(bob._store, "async_transaction", before_publish)
    if during_download:
        server.failure = "hold download"
    async with running(bob):
        checkpoint = server.download if during_download else saved
        await asyncio.wait_for(checkpoint.wait(), 5)
        await alice.client.room_invite(ROOM, BOB)
        await receive(bob, "replacement", server.inbox.pop(BOB))
        server.release_download.set()
        await asyncio.wait_for(saved.wait(), 5)
    bob = reopen(BOB)
    assert decrypt(bob, old).body == "old"
    async with running(bob):
        await bob.ack(await history_batch(bob))
        await asyncio.wait_for(bob.wait_for_room_history(ROOM), 2)


@pytest.mark.asyncio
async def test_history_wait_uses_durable_ack_after_caller_cancellation(
    rig, monkeypatch
):
    server, alice, bob, _ = rig
    await send_history(server, alice, bob)
    assert await accept(bob)
    async with running(bob):
        batch = await history_batch(bob)
        started, release, _ = held_commit(monkeypatch, bob._store)
        ack = asyncio.create_task(bob.ack(batch))
        try:
            assert await asyncio.to_thread(started.wait, 5)
            ack.cancel()
            with pytest.raises(asyncio.CancelledError):
                await ack
        finally:
            release.set()
        await asyncio.wait_for(bob.wait_for_room_history(ROOM), 2)
        assert bob._store.acked_sequence >= batch.sequence


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rig", [settings(room_subscriptions={ROOM: {}})], indirect=True
)
@pytest.mark.parametrize("value", ["shared", "world_readable", "invited", "joined"])
async def test_sliding_shares_with_invitees_absent_from_lazy_state(rig, value):
    server, alice, bob, _ = rig
    server.invites = [member("$unseen", "invite", BOB)]
    await alice._accept_response(
        window(state=[member("$join", "join"), ENCRYPTION, visibility(value)])
    )
    await settle(alice)
    assert BOB not in alice.client.rooms[ROOM].invited_users
    content = {"msgtype": "m.text", "body": "sliding"}
    if value != "joined":
        with pytest.raises(OlmUnverifiedDeviceError):
            await alice.client.room_encrypt(ROOM, "m.room.message", content)
        assert not server.inbox[BOB]
        encrypted = await alice.client.room_encrypt(
            ROOM, "m.room.message", content, ignore_unverified_devices=True
        )
    else:
        encrypted = await alice.client.room_encrypt(ROOM, "m.room.message", content)
    if value == "joined":
        assert "invited members" not in server.events and not server.inbox[BOB]
    else:
        assert "invited members" in server.events
        await receive(bob, "keys", server.inbox[BOB])
        assert decrypt(bob, encrypted).body == "sliding"


@pytest.mark.asyncio
async def test_invite_shares_with_device_that_returns_with_same_keys(rig):
    server, alice, _, _ = rig
    await joined_state(alice, "shared", [ENCRYPTION])
    new_history(alice, 1)
    await alice.client.keys_query({BOB})
    assert not alice.client.device_store[BOB]["BOB"].deleted
    server.query_answer = lambda _: web.json_response({"device_keys": {BOB: {}}})
    await alice.client.keys_query({BOB})
    assert alice.client.device_store[BOB]["BOB"].deleted
    server.query_answer = None
    assert isinstance(await alice.client.room_invite(ROOM, BOB), RoomInviteResponse)
    assert not alice.client.device_store[BOB]["BOB"].deleted
    assert len(server.inbox[BOB]) == 1


@pytest.mark.asyncio
async def test_nonempty_visibility_state_key_cannot_share_history(rig):
    server, alice, _, _ = rig
    await joined_state(alice, "joined", [ENCRYPTION, visibility("joined")])
    await alice.client.share_group_session(ROOM)
    group = alice.client.olm.outbound_group_sessions[ROOM]
    await joined_state(alice, "other", [dict(visibility("shared"), state_key="other")])
    assert alice.client.rooms[ROOM].history_visibility == "joined"
    assert alice.client.olm.outbound_group_sessions[ROOM] is group
    assert isinstance(await alice.client.room_invite(ROOM, BOB), RoomInviteResponse)
    assert not server.inbox[BOB]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rig", [settings(room_subscriptions={ROOM: {}})], indirect=True
)
async def test_sliding_recipient_lookup_excludes_stale_local_invites(rig):
    server, alice, _, _ = rig
    await alice._accept_response(
        window(
            state=[
                member("$join", "join"),
                ENCRYPTION,
                member("$invited", "invite", BOB),
            ]
        )
    )
    await settle(alice)
    assert BOB in alice.client.rooms[ROOM].invited_users
    await alice.client.room_encrypt(
        ROOM,
        "m.room.message",
        {"msgtype": "m.text", "body": "after decline"},
        ignore_unverified_devices=True,
    )
    assert "invited members" in server.events
    assert not server.inbox[BOB]


@pytest.mark.asyncio
async def test_join_requires_http_success_to_accept_history(rig):
    server, alice, bob, _ = rig
    await joined_state(alice, "shared", [ENCRYPTION])
    new_history(alice, 1)
    assert isinstance(await alice.client.room_invite(ROOM, BOB), RoomInviteResponse)
    await receive(bob, "notice", server.inbox.pop(BOB), invite=True)
    server.failure = "join"
    assert isinstance(await bob.client.join("#room:example.org"), JoinResponse)
    assert ROOM not in bob._history.invites


@pytest.mark.asyncio
@pytest.mark.parametrize("leave_in_state", [True, False], ids=["state", "timeline"])
async def test_direct_rejoin_imports_history_after_sync(rig, leave_in_state):
    server, alice, bob, _ = rig
    old = await send_history(server, alice, bob)
    assert isinstance(await bob.client.join(ROOM), JoinResponse)

    payload = json.loads(response(token="joined", messages=0))
    room = payload["rooms"]["join"][ROOM]
    leave = member("$old-leave", "leave", BOB)
    room["state"]["events"] = [ENCRYPTION, leave] if leave_in_state else [ENCRYPTION]
    timeline = [] if leave_in_state else [member("$old-join", "join", BOB), leave]
    room["timeline"]["events"] = timeline + [
        member("$invite", "invite", BOB),
        member("$join", "join", BOB),
    ]
    await bob._accept_response(json.dumps(payload).encode())
    await settle(bob)
    assert bob._history.due(ROOM)

    async with running(bob):
        batch = await history_batch(bob)
        await bob.ack(batch)
        assert decrypt(bob, old).body == "old"


@pytest.mark.asyncio
@pytest.mark.parametrize("fresh_invite_only", [False, True])
@pytest.mark.parametrize("order", ["reply-first", "sync-first", "late-reply"])
async def test_membership_boundary_clears_history_acceptance(
    rig, fresh_invite_only, order
):
    server, alice, bob, _ = rig
    await send_history(server, alice, bob)

    async def sync_join():
        await joined_state(bob, "joined", [member("$join", "join", BOB)])

    async def sync_departure_and_invite():
        if not fresh_invite_only:
            room = {"timeline": {"events": [member("$leave", "leave", BOB)]}}
            await bob._accept_response(
                json.dumps(
                    {"next_batch": "left", "rooms": {"leave": {ROOM: room}}}
                ).encode()
            )
            await settle(bob)
            assert ROOM not in bob._history.invites
        await receive(bob, "fresh-invite", invite=True)

    if order != "reply-first":
        server.failure = "hold join"
        join = asyncio.create_task(bob.client.join("#room:example.org"))
        try:
            await asyncio.wait_for(server.join_started.wait(), 5)
            await sync_join()
            if order == "late-reply":
                await sync_departure_and_invite()
        finally:
            server.release_join.set()
            assert isinstance(await join, JoinResponse)
    else:
        assert isinstance(await bob.client.join(ROOM), JoinResponse)
        await receive(bob, "invite-echo", invite=True)
        assert bob._history.due(ROOM)
        await sync_join()

    if order != "late-reply":
        assert bob._history.due(ROOM)
        await sync_departure_and_invite()
    assert ROOM not in bob._history.invites
    assert not bob._history.due(ROOM)
    assert server.events.count("download") == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rig", [None, (None, settings())], ids=["classic", "sliding"], indirect=True
)
async def test_live_departure_and_rejoin_retires_accepted_history(rig):
    server, alice, bob, _ = rig
    await joined_state(alice, "shared", [ENCRYPTION])
    new_history(alice, 1)
    assert isinstance(await alice.client.room_invite(ROOM, BOB), RoomInviteResponse)
    events = server.inbox.pop(BOB)
    invite = member("$invite", "invite", BOB)
    state = [ENCRYPTION, member("$first-join", "join", BOB)]
    if bob._sliding is None:
        await receive(bob, "invited", events, invite=True)
    else:
        await bob._accept_response(
            json.dumps(
                {
                    "pos": "invited",
                    "rooms": {
                        ROOM: {"membership": "invite", "stripped_state": [invite]}
                    },
                    "extensions": {
                        "to_device": {"next_batch": "td1", "events": events}
                    },
                }
            ).encode()
        )
        await settle(bob)
    assert isinstance(await bob.client.join(ROOM), JoinResponse)
    if bob._sliding is None:
        joined = json.loads(response(token="joined", messages=0))
        joined["rooms"]["join"][ROOM]["state"]["events"] = state
        await bob._accept_response(json.dumps(joined).encode(), full_state=True)
    else:
        await bob._accept_response(window(pos="joined", state=state))
    await settle(bob)
    assert bob._metadata[ROOM]["baseline"] and bob._history.due(ROOM)

    timeline = [
        member(f"$next-{value}", value, BOB) for value in ("leave", "invite", "join")
    ]
    if bob._sliding is None:
        raw = json.loads(response(token="rejoined", messages=0))
        room = raw["rooms"]["join"][ROOM]
        room["state"]["events"] = []
        room["timeline"]["events"] = timeline
    else:
        raw = json.loads(
            window(pos="rejoined", initial=False, state=[], num_live=len(timeline))
        )
        raw["rooms"][ROOM]["timeline"] = timeline
    await bob._accept_response(json.dumps(raw).encode())
    records = await settle(bob)
    assert [record.membership.current for record in records if record.membership] == [
        "leave",
        "invite",
        "join",
    ]
    assert bob._metadata[ROOM]["membership"] == "join"
    assert ROOM not in bob._history.invites
    assert not bob._history.due(ROOM)


@pytest.mark.asyncio
async def test_local_join_uses_invite_from_captured_sync_tail(rig, monkeypatch):
    server, alice, bob, _ = rig
    await joined_state(alice, "shared", [ENCRYPTION])
    old = new_history(alice, 1)
    await alice.client.room_invite(ROOM, BOB)
    await receive(bob, "before-invite")
    payload = json.loads(response(token="with-invite", messages=0))
    rooms = payload["rooms"]
    unrelated = rooms["join"].pop(ROOM)
    unrelated["timeline"].update(limited=True, prev_batch="gap")
    rooms["join"]["!other:example.org"] = unrelated
    rooms["invite"] = {
        ROOM: {"invite_state": {"events": [member("$invite", "invite", BOB)]}}
    }
    payload["to_device"] = {"events": server.inbox.pop(BOB)}
    await bob._capture_response(json.dumps(payload).encode())
    assert ROOM not in bob.client.invited_rooms and not bob._input_prepared()

    waiting_for_input = asyncio.Event()
    wait = bob._changed.wait

    async def wait_for_input():
        waiting_for_input.set()
        await wait()

    monkeypatch.setattr(bob._changed, "wait", wait_for_input)
    join = asyncio.create_task(accept(bob))
    try:
        await asyncio.wait_for(waiting_for_input.wait(), 5)
        async with running(bob):
            await drain_sync(bob)
            assert await asyncio.wait_for(join, 5)
            assert bob._history.invites[ROOM]["sender"] == USER
            await bob.ack(await history_batch(bob))
            assert decrypt(bob, old).body == "old"
    finally:
        join.cancel()
        await asyncio.gather(join, return_exceptions=True)


@pytest.mark.asyncio
async def test_direct_join_does_not_adopt_another_inviter_while_waiting(rig):
    server, _, bob, _ = rig
    await receive(bob, "first-invite", invite=True)
    server.failure = "hold join"
    join = asyncio.create_task(bob.client.join(ROOM))
    try:
        await asyncio.wait_for(server.join_started.wait(), 5)
        await receive(bob, "second-invite", invite=True, inviter="@carol:example.org")
    finally:
        server.release_join.set()
        assert isinstance(await join, JoinResponse)
    assert ROOM not in bob._history.invites


@pytest.mark.asyncio
async def test_classic_joined_roster_supersedes_stale_invite(rig):
    server, alice, bob, _ = rig
    await joined_state(
        alice,
        "invited",
        [ENCRYPTION, visibility("joined"), member("$invited", "invite", BOB)],
    )
    assert BOB in alice.client.rooms[ROOM].invited_users
    assert isinstance(await bob.client.join(ROOM), JoinResponse)
    server.joined[BOB] = {}
    content = await alice.client.room_encrypt(
        ROOM,
        "m.room.message",
        {"msgtype": "m.text", "body": "current"},
        ignore_unverified_devices=True,
    )
    await joined_state(alice, "joined", [member("$bob-joined", "join", BOB)])
    await receive(bob, "keys", server.inbox[BOB])
    assert decrypt(bob, content).body == "current"


@pytest.mark.asyncio
async def test_bundle_key_export_reimport_keeps_shared_by(rig, tmp_path):
    server, alice, bob, reopen = rig
    old = await send_history(server, alice, bob)
    assert await accept(bob)
    async with running(bob):
        await bob.ack(await history_batch(bob))
        assert decrypt(bob, old).key_shared_by == USER
        export = str(tmp_path / "keys.txt")
        await bob.client.export_keys(export, "example-passphrase")
        await bob.client.import_keys(export, "example-passphrase")
        assert decrypt(bob, old).key_shared_by == USER
    bob = reopen(BOB)
    event = decrypt(bob, old)
    assert event.key_shared_by == USER and not event.verified
