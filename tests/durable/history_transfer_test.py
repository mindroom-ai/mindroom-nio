"""Use real accounts and the durable test homeserver for invite-time history."""

import asyncio
import json
from collections import defaultdict
from contextlib import suppress
from uuid import UUID

import pytest
import pytest_asyncio
from aiohttp import web

from nio import AsyncClient, Event, RoomInviteResponse
from nio.crypto.cross_signing import CrossSigningIdentity, cross_signing_sidecar_path
from nio.durable import RecordKind

from .client_test import ROOM, USER, open_session, response
from .history_test import visibility
from .recipient_send_test import ENCRYPTION
from .recovery_test import member
from .runner_test import homeserver
from .sliding_test import settle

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
        await self.stop.wait()
        return web.json_response({"next_batch": "unused"})

    async def query(self, request):
        users = (await request.json())["device_keys"]
        self.events.append("query")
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

    async def http(self, request):
        if request.path.endswith("/upload"):
            self.events.append("upload")
            assert request.content_type == "application/octet-stream"
            if self.failure == "upload":
                return web.json_response({"errcode": "M_FORBIDDEN"}, status=403)
            self.media.append(await request.read())
            return web.json_response(
                {"content_uri": f"mxc://example.org/{len(self.media)}"}
            )
        if "/download/" in request.path:
            self.events.append("download")
            return web.Response(body=self.media[int(request.path.split("/")[-1]) - 1])
        if "/sendToDevice/" in request.path:
            self.events.append("bundle")
            if self.failure == "bundle":
                return web.json_response({"errcode": "M_FORBIDDEN"}, status=403)
            messages = (await request.json())["messages"]
            for user, devices in messages.items():
                self.inbox[user].extend(
                    {"type": "m.room.encrypted", "sender": USER, "content": value}
                    for value in devices.values()
                )
            return web.json_response({})
        if request.path.endswith("/invite"):
            self.events.append("invite")
            self.invite = await request.json()
            if self.failure == "invite":
                return web.json_response({"errcode": "M_FORBIDDEN"}, status=403)
            return web.json_response({})
        if "/join/" in request.path:
            self.events.append("join")
            return web.json_response({"room_id": ROOM})
        if request.path.endswith("/joined_members"):
            return web.json_response({"joined": {USER: {}}})
        raise AssertionError(request.path)


@pytest_asyncio.fixture
async def rig(tmp_path):
    server = HistoryServer()
    async with homeserver(
        server.sync, query=server.query, claim=server.claim, membership=server.http
    ) as (url, _):
        sessions = []

        def open_client(user):
            device = "ALICE" if user == USER else "BOB"
            client = AsyncClient(url, user, device)
            client.restore_login(user, device, "test-token")
            session = open_session(tmp_path / device, client)
            sessions.append(session)
            return session

        alice, bob = open_client(USER), open_client(BOB)
        for session in (alice, bob):
            server.register(session)
        try:
            yield server, alice, bob, open_client
        finally:
            server.stop.set()
            for session in reversed(sessions):
                await session.close()
                await session.client.close()


async def joined_state(session, token, state):
    payload = json.loads(response(token=token, messages=0))
    payload["rooms"]["join"][ROOM]["state"]["events"].extend(state)
    await session._accept_response(json.dumps(payload).encode())
    await settle(session)


async def receive(session, token, events=(), *, invite=False):
    payload = {"next_batch": token, "to_device": {"events": list(events)}}
    if invite:
        event = member("$invite", "invite", BOB)
        event["sender"] = USER
        payload["rooms"] = {"invite": {ROOM: {"invite_state": {"events": [event]}}}}
    await session._accept_response(json.dumps(payload).encode())
    return await settle(session)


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


async def history_batch(session):
    async with asyncio.timeout(8):
        while True:
            await session.wait_for_work()
            batch = await session.next_batch()
            if any(record.kind == RecordKind.ROOM_HISTORY for record in batch.records):
                return batch
            await session.ack(batch)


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
    assert await bob.change_membership(
        operation_id=UUID(int=2),
        room_id=ROOM,
        previous_membership=None,
        previous_epoch=0,
        current_membership="join",
    )
    runner = asyncio.create_task(bob.run())
    try:
        batch = await history_batch(bob)
        assert batch.records[0].source == {"sender": USER}
        assert len(list(bob.client.olm.inbound_group_store)) == count
        event = decrypt(bob, old)
        assert (
            event.body == "old" and not event.verified and event.key_shared_by == USER
        )
        await bob.ack(batch)
        await bob.wait_for_room_history(ROOM)
    finally:
        await bob.close()
        with suppress(asyncio.CancelledError):
            await runner
