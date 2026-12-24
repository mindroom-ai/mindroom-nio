"""Devices discovered during durable room preparation can read the event."""

import asyncio
import json
from contextlib import asynccontextmanager

import pytest
import vodozemac
from aiohttp import web

from nio.crypto import Olm
from nio.rooms import MatrixRoom
from nio.store import SqliteMemoryStore

from .client_test import ROOM, USER, client, open_session, response
from .recipient_send_test import (
    ENCRYPTION,
    emit_room_event,
    expect_denied,
    inbound_room_key,
)
from .recovery_test import member
from .runner_test import homeserver
from .sliding_test import settle

PEER = "@peer:example.org"


def denied():
    return web.json_response({"errcode": "M_FORBIDDEN"}, status=403)


class Recipient:
    def __init__(self):
        self.devices = {
            device: Olm(PEER, device, SqliteMemoryStore(PEER, device))
            for device in ("FIRST", "SECOND")
        }
        keys = {device: peer.share_keys() for device, peer in self.devices.items()}
        self.device_keys = {device: keys[device]["device_keys"] for device in keys}
        self.one_time_keys = {
            device: iter(keys[device]["one_time_keys"].items()) for device in keys
        }
        self.advertised = {"FIRST"}
        self.unavailable_keys = set()
        self.query_failures = set()
        self.claim_failures = set()
        self.before_query = None
        self.before_claim = None
        self.queries = 0
        self.claims = []
        self.shares = []
        self.sent = []

    async def query(self, request):
        assert set((await request.json())["device_keys"]) == {PEER}
        self.queries += 1
        if self.before_query:
            await self.before_query()
        if self.queries in self.query_failures:
            return denied()
        return web.json_response(
            {"device_keys": {PEER: {d: self.device_keys[d] for d in self.advertised}}}
        )

    async def claim(self, request):
        [requested] = (await request.json())["one_time_keys"].values()
        assert requested == dict.fromkeys(requested, "signed_curve25519")
        self.claims.append(set(requested))
        if self.before_claim:
            await self.before_claim()
        if len(self.claims) in self.claim_failures:
            return denied()
        return web.json_response(
            {
                "one_time_keys": {
                    PEER: {
                        device: dict([next(self.one_time_keys[device])])
                        for device in requested.keys() - self.unavailable_keys
                    }
                }
            }
        )

    async def membership(self, request):
        if request.path.endswith("/joined_members"):
            return web.json_response({"joined": {PEER: {}}})
        if "/sendToDevice/m.room.encrypted/" in request.path:
            self.shares.append((await request.json())["messages"][PEER])
            return web.json_response({})
        if "/send/m.room.encrypted/" in request.path:
            self.sent.append(await request.json())
            return web.json_response({"event_id": "$sent"})
        raise AssertionError(request.path)

    async def emit(self, body="first"):
        await emit_room_event(
            self.client,
            self.operation,
            self.sent,
            {"msgtype": "m.text", "body": body},
            body,
        )

    async def changed(self):
        await self.session._accept_response(
            json.dumps(
                {"next_batch": "devices", "device_lists": {"changed": [PEER]}}
            ).encode()
        )
        await settle(self.session)
        assert self.client.should_query_keys

    async def assert_delivery(self, *receivers):
        await self.emit("next")
        assert len(self.sent) == 2
        assert [set(share) for share in self.shares] == [set(receivers)]
        for device in receivers:
            inbound = inbound_room_key(
                self.devices[device].account, self.shares[0][device]
            )
            for event, body in zip(self.sent, ("first", "next"), strict=True):
                assert event["algorithm"] == "m.megolm.v1.aes-sha2"
                ciphertext = vodozemac.MegolmMessage.from_base64(event["ciphertext"])
                assert json.loads(inbound.decrypt(ciphertext).plaintext)["content"] == {
                    "msgtype": "m.text",
                    "body": body,
                }


@asynccontextmanager
async def recipient(tmp_path, *, members_synced=False, operation="room_send"):
    peer = Recipient()
    async with homeserver(
        None, query=peer.query, claim=peer.claim, membership=peer.membership
    ) as (url, _):
        peer.client = client()
        peer.client.homeserver = url
        peer.session = open_session(tmp_path, peer.client)
        peer.operation = operation
        room = MatrixRoom(ROOM, USER, encrypted=True)
        room.add_member(PEER, None, None)
        room.members_synced = members_synced
        peer.client.rooms[ROOM] = room
        try:
            yield peer
        finally:
            await peer.session.close()
            await peer.client.close()
            for device in peer.devices.values():
                device.store.database.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["room_send", "room_encrypt"])
async def test_retry_discovers_device_from_retained_query(tmp_path, operation):
    async with recipient(tmp_path, operation=operation) as peer:
        peer.query_failures = {1}
        await expect_denied(peer.emit())
        assert not peer.client.should_query_keys
        assert not peer.sent and not peer.shares

        await peer.emit()
        await peer.assert_delivery("FIRST")
        assert peer.queries == 2


@pytest.mark.asyncio
async def test_send_during_inflight_maintenance_query(tmp_path):
    async with recipient(tmp_path, members_synced=True) as peer:
        query_started, answer = asyncio.Event(), asyncio.Event()

        async def hold_query():
            query_started.set()
            await answer.wait()

        peer.before_query = hold_query
        await peer.changed()
        async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
            tasks.create_task(peer.session._outbound.maintain())
            await query_started.wait()
            tasks.create_task(peer.emit())
            await asyncio.sleep(0)  # Let the send reach the share lock.
            answer.set()

        await peer.assert_delivery("FIRST")
        assert peer.queries == 1


@pytest.mark.asyncio
async def test_peer_leaves_during_retained_query_replay(tmp_path):
    async with recipient(tmp_path, members_synced=True) as peer:
        initial = json.loads(response(messages=0))
        initial["rooms"]["join"][ROOM]["state"]["events"].extend(
            [member("$peer-join", "join", PEER), ENCRYPTION]
        )
        await peer.session._accept_response(
            json.dumps(initial).encode(), full_state=True
        )
        await settle(peer.session)
        assert peer.client.rooms[ROOM].members_synced
        assert PEER in peer.client.rooms[ROOM].users
        peer.query_failures = {1}
        await expect_denied(peer.client.keys_query({PEER}))

        async def leave():
            sync = json.loads(response(token="peer-left", messages=0))
            sync["rooms"]["join"][ROOM]["state"]["events"] = [
                member("$peer-leave", "leave", PEER)
            ]
            await peer.session._accept_response(json.dumps(sync).encode())
            await settle(peer.session)
            assert set(peer.client.rooms[ROOM].users) == {USER}

        peer.before_query = leave
        peer.claim_failures = {1}
        await peer.emit()

        assert peer.queries == 2
        assert not peer.claims and not peer.shares
        [event] = peer.sent
        assert event["algorithm"] == "m.megolm.v1.aes-sha2"
        assert event["ciphertext"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "members_synced, late_failure",
    [
        pytest.param(False, False, id="fresh-roster"),
        pytest.param(True, False, id="synced-roster"),
        pytest.param(False, True, id="late-claim-fails"),
    ],
)
async def test_maintenance_adds_device_during_claim(
    tmp_path, members_synced, late_failure
):
    async with recipient(tmp_path, members_synced=members_synced) as peer:
        if members_synced:
            await peer.client.keys_query({PEER})
        if late_failure:
            peer.claim_failures = {2}

        async def add_device():
            if len(peer.claims) == 1:
                peer.advertised.add("SECOND")
                await peer.changed()
                tasks.create_task(peer.session._outbound.maintain())
                await asyncio.sleep(0)  # Queue behind the current claim.

        peer.before_claim = add_device
        async with asyncio.TaskGroup() as tasks:
            if late_failure:
                await expect_denied(peer.emit())
                assert not peer.sent and not peer.shares
                await peer.emit()
            else:
                await peer.emit()

        await peer.assert_delivery("FIRST", "SECOND")
        assert peer.claims[:2] == [{"FIRST"}, {"SECOND"}]


@pytest.mark.asyncio
async def test_claim_with_no_key_is_not_repeated(tmp_path):
    async with recipient(tmp_path) as peer:
        peer.advertised.add("SECOND")
        peer.unavailable_keys = {"SECOND"}
        await peer.emit()
        await peer.assert_delivery("FIRST")
        assert peer.claims == [{"FIRST", "SECOND"}]


@pytest.mark.asyncio
@pytest.mark.parametrize("retained", [False, True], ids=["ordinary", "retained"])
async def test_maintenance_removes_device_during_claim(tmp_path, retained):
    async with recipient(tmp_path) as peer:
        peer.advertised.add("SECOND")
        if retained:
            peer.claim_failures = {1}
            await expect_denied(peer.emit())
            assert not peer.sent and not peer.shares

        async def remove_device():
            if "SECOND" in peer.advertised:
                peer.advertised.remove("SECOND")
                await peer.changed()
                tasks.create_task(peer.session._outbound.maintain())
                await asyncio.sleep(0)  # Queue during the claim or its replay.

        peer.before_claim = remove_device
        async with asyncio.TaskGroup() as tasks:
            await peer.emit()

        await peer.assert_delivery("FIRST")
        assert peer.client.olm.device_store[PEER]["SECOND"].deleted
