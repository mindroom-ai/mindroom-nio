"""Public crypto operations retain facts before HTTP and survive restart."""

import asyncio
import json
import threading
from dataclasses import replace

import pytest
import vodozemac
from aiohttp import ClientSession, web
from unpaddedbase64 import decode_base64

from nio.crypto import Olm, TrustState
from nio.store import SqliteMemoryStore
from nio.durable.codec import restore_event
from nio.durable.transport import HttpError
from nio.events import RoomKeyRequest
from nio.event_builders import ToDeviceMessage
from nio.exceptions import (
    EncryptionError,
    LocalProtocolError,
    MembersSyncError,
    OlmUnverifiedDeviceError,
    RoomRecipientsChangedError,
)
from nio.responses import JoinedMembersError
from nio.rooms import MatrixRoom

from .client_test import ROOM, USER, client, open_session
from .crypto_test import missing_event, publish_account, queue_dummy, room_key_request
from .runner_test import drain_sync, homeserver
from .store_test import held_commit


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [False, True])
async def test_public_key_share_decision_survives_owned_runner_restart(
    tmp_path, cancel
):
    session = open_session(tmp_path)
    with session._store.transaction():
        publish_account(session.client.olm)
        peer, device = queue_dummy(session.client.olm)
        session.client.olm.outgoing_to_device_messages.clear()
        request, group = room_key_request(session.client.olm)
        group.shared = True
        ciphertext = group.encrypt("retained room secret")
        session._crypto.capture()
    await session._accept_response(
        json.dumps(
            {"next_batch": "s1", "to_device": {"events": [request.source]}}
        ).encode()
    )
    batch = await session.next_batch()
    assert batch is not None
    replayed = next(restore_event(record) for record in batch.records if record.route)
    assert isinstance(replayed, RoomKeyRequest)
    await session.close()

    session = open_session(tmp_path)
    try:
        batch = await session.next_batch()
        replayed = next(
            restore_event(record) for record in batch.records if record.route
        )
        assert session.client.get_active_key_requests(USER, "OTHER") == [replayed]
        session.client.verify_device(session.client.olm.device_store[USER]["OTHER"])
        decide = (
            session.client.cancel_key_share
            if cancel
            else session.client.continue_key_share
        )
        assert decide(replayed)
        await session.ack(batch)
    finally:
        await session.close()

    sent = []
    stop = asyncio.Event()

    async def sync(_):
        await stop.wait()
        return web.json_response({"next_batch": "s2"})

    async def send(request):
        sent.append(await request.json())
        return web.json_response({})

    async with homeserver(sync, membership=send) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        task = asyncio.create_task(session.run())
        try:
            await drain_sync(session)
            await session.quiesce()
            await task
            assert nio_client.get_active_key_requests(USER, "OTHER") == []
            if cancel:
                assert sent == []
            else:
                assert len(sent) == 1
                content = sent[0]["messages"][USER]["OTHER"]
                encrypted = content["ciphertext"][device.curve25519]
                message = vodozemac.AnyOlmMessage.from_parts(
                    encrypted["type"], decode_base64(encrypted["body"])
                )
                _, clear = peer.create_inbound_session(content["sender_key"], message)
                share = json.loads(clear)
                assert share["type"] == "m.forwarded_room_key"
                inbound = vodozemac.InboundGroupSession.import_session(
                    vodozemac.ExportedSessionKey(share["content"]["session_key"])
                )
                assert (
                    inbound.decrypt(
                        vodozemac.MegolmMessage.from_base64(ciphertext)
                    ).plaintext
                    == b"retained room secret"
                )
        finally:
            stop.set()
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_public_to_device_retries_exact_request_after_cancel(tmp_path):
    received = asyncio.Event()
    release = asyncio.Event()
    requests = []

    async def send(request):
        requests.append((request.path, await request.text()))
        if len(requests) == 1:
            received.set()
            await release.wait()
        return web.json_response({})

    async with homeserver(None, membership=send) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        message = ToDeviceMessage("org.example.notice", USER, "OTHER", {"value": 1})
        first = asyncio.create_task(nio_client.to_device(message, "stable-send"))
        try:
            async with asyncio.timeout(3):
                await received.wait()
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            release.set()
            await nio_client.to_device(message, "stable-send")
            assert len(requests) == 2
            assert requests[0] == requests[1]
            assert not nio_client.outgoing_to_device_messages
        finally:
            release.set()
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_unverified_group_share_leaves_session_usable(tmp_path):
    sent = []

    async def send(request):
        sent.append(await request.json())
        return web.json_response({})

    async with homeserver(None, membership=send) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        with session._store.transaction():
            publish_account(nio_client.olm)
            _, device = queue_dummy(nio_client.olm)
            nio_client.olm.outgoing_to_device_messages.clear()
            session._crypto.capture()
        room = MatrixRoom(ROOM, USER, encrypted=True)
        room.add_member(USER, "Alice", None)
        room.members_synced = True
        nio_client.rooms[ROOM] = room
        try:
            with pytest.raises(OlmUnverifiedDeviceError):
                await nio_client.share_group_session(ROOM)
            assert sent == []
            nio_client.verify_device(device)
            result = await nio_client.share_group_session(ROOM)
            assert result.users_shared_with == {(USER, "OTHER")}
            assert nio_client.olm.outbound_group_sessions[ROOM].shared
            assert len(sent) == 1
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_failed_verification_commit_prevents_later_key_forward(
    tmp_path, monkeypatch
):
    sent = []

    async def send(request):
        sent.append(await request.json())
        return web.json_response({})

    async with homeserver(None, membership=send) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        with session._store.transaction():
            publish_account(nio_client.olm)
            _, device = queue_dummy(nio_client.olm)
            nio_client.olm.outgoing_to_device_messages.clear()
            request, group = room_key_request(nio_client.olm)
            group.shared = True
            session._crypto.capture()

        def fail_commit(conn):
            raise RuntimeError("injected commit failure")

        try:
            with monkeypatch.context() as commit_failure:
                commit_failure.setattr(session._store._writer, "_commit", fail_commit)
                with pytest.raises(RuntimeError, match="injected commit failure"):
                    nio_client.verify_device(device)
            error = None
            try:
                await session._accept_response(
                    json.dumps(
                        {
                            "next_batch": "s1",
                            "to_device": {"events": [request.source]},
                        }
                    ).encode()
                )
                await session._maintain_crypto()
            except LocalProtocolError as caught:
                error = caught
            assert sent == []
            assert error is not None and "poisoned" in str(error)
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("initial_change", "failed_change", "persisted_state"),
    [
        (None, "verify_device", TrustState.unset),
        ("verify_device", "unverify_device", TrustState.verified),
        (None, "blacklist_device", TrustState.unset),
        ("blacklist_device", "unblacklist_device", TrustState.blacklisted),
        (None, "ignore_device", TrustState.unset),
        ("ignore_device", "unignore_device", TrustState.ignored),
    ],
)
async def test_failed_public_trust_commit_discards_client_and_restores_from_sqlite(
    tmp_path, monkeypatch, initial_change, failed_change, persisted_state
):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    with session._store.transaction():
        publish_account(nio_client.olm)
        _, device = queue_dummy(nio_client.olm)
    if initial_change is not None:
        assert getattr(nio_client, initial_change)(device)

    def fail_commit(conn):
        raise RuntimeError("injected commit failure")

    with monkeypatch.context() as commit_failure:
        commit_failure.setattr(session._store._writer, "_commit", fail_commit)
        with pytest.raises(RuntimeError, match="injected commit failure"):
            getattr(nio_client, failed_change)(device)
    assert nio_client.disposed is True
    assert session.closed is False
    assert session.poisoned is True
    await session.close()
    await nio_client.close()

    reopened = open_session(tmp_path)
    try:
        restored = reopened.client.olm.device_store[USER]["OTHER"]
        assert restored.trust_state is persisted_state
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_outgoing_member_query_cannot_rewrite_recovery_projection(tmp_path):
    async def members(_):
        return web.json_response(
            {
                "joined": {
                    "@new:example.org": {"display_name": "New", "avatar_url": None}
                }
            }
        )

    async with homeserver(None, membership=members) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        room = MatrixRoom(ROOM, USER, encrypted=True)
        room.add_member(USER, "Alice", None)
        nio_client.rooms[ROOM] = room
        try:
            result = await nio_client.joined_members(ROOM)
            assert [member.user_id for member in result.members] == ["@new:example.org"]
            assert set(room.users) == {USER}
            assert not room.members_synced
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status, errcode",
    [
        (403, "M_FORBIDDEN"),
        (404, "M_NOT_FOUND"),
        (429, "M_LIMIT_EXCEEDED"),
        (503, "M_UNKNOWN"),
    ],
)
async def test_public_member_query_returns_error_without_reusing_recipients(
    tmp_path, status, errcode
):
    async def members(_):
        return web.json_response(
            {"errcode": errcode, "error": "Room unavailable"},
            status=status,
            headers={"Retry-After": "0"},
        )

    async with homeserver(None, membership=members) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        room = MatrixRoom(ROOM, USER, encrypted=True)
        room.add_member(USER, "Alice", None)
        nio_client.rooms[ROOM] = room
        session._outbound.member_cache[ROOM] = [USER]
        try:
            result = await nio_client.joined_members(ROOM)
            assert isinstance(result, JoinedMembersError)
            assert result.status_code == errcode
            assert result.http_status == status
            assert result.room_id == ROOM
            assert str(status) in result.message
            assert set(room.users) == {USER}
            assert not room.members_synced
            assert ROOM not in session._outbound.member_cache

            with pytest.raises(HttpError) as failure:
                await session._outbound.ensure_members(ROOM)
            assert failure.value.status == status
            with pytest.raises(MembersSyncError):
                nio_client.encrypt(
                    ROOM, "m.room.message", {"msgtype": "m.text", "body": "secret"}
                )
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_group_ciphertext_survives_cancel_and_restart(tmp_path):
    received = asyncio.Event()
    release = asyncio.Event()
    requests = []

    async def send(request):
        requests.append((request.path, await request.text()))
        if len(requests) == 1:
            received.set()
            await release.wait()
        return web.json_response({})

    async with homeserver(None, membership=send) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        with session._store.transaction():
            publish_account(nio_client.olm)
            peer, device = queue_dummy(nio_client.olm)
            nio_client.olm.outgoing_to_device_messages.clear()
            nio_client.verify_device(device)
            session._crypto.capture()
        room = MatrixRoom(ROOM, USER, encrypted=True)
        room.add_member(USER, "Alice", None)
        room.members_synced = True
        nio_client.rooms[ROOM] = room
        sharing = asyncio.create_task(nio_client.share_group_session(ROOM))
        try:
            async with asyncio.timeout(3):
                await received.wait()
            sharing.cancel()
            with pytest.raises(asyncio.CancelledError):
                await sharing
            await session.close()
            await nio_client.close()
            nio_client = client()
            nio_client.homeserver = url
            session = open_session(tmp_path, nio_client)
            release.set()
            await session._maintain_crypto()
            assert len(requests) == 2
            assert requests[0] == requests[1]
            content = json.loads(requests[1][1])["messages"][USER]["OTHER"]
            encrypted = content["ciphertext"][device.curve25519]
            message = vodozemac.AnyOlmMessage.from_parts(
                encrypted["type"], decode_base64(encrypted["body"])
            )
            _, clear = peer.create_inbound_session(content["sender_key"], message)
            assert json.loads(clear)["type"] == "m.room_key"
        finally:
            release.set()
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_blacklist_during_group_chunk_commit_discards_the_unsent_request(
    tmp_path, monkeypatch
):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    store = session._store
    with store.transaction():
        publish_account(nio_client.olm)
        _, device = queue_dummy(nio_client.olm)
        nio_client.olm.outgoing_to_device_messages.clear()
        nio_client.verify_device(device)
        session._crypto.capture()
    room = MatrixRoom(ROOM, USER, encrypted=True)
    room.add_member(USER, None, None)
    room.members_synced = True
    nio_client.rooms[ROOM] = room
    requests = []

    async def request(method, path, body=None):
        requests.append(path)
        return b"{}"

    monkeypatch.setattr(session._transport, "request", request)
    started, release, _ = held_commit(monkeypatch, store)
    sharing = asyncio.create_task(nio_client.share_group_session(ROOM))
    try:
        assert await asyncio.to_thread(started.wait, 5)
        pending = session._crypto._pending()
        assert pending and device.id in json.loads(pending[0].body)["messages"][USER]
        release.set()
        assert nio_client.blacklist_device(device)
        assert ROOM not in nio_client.olm.outbound_group_sessions
        with pytest.raises(RoomRecipientsChangedError):
            await sharing
        assert not requests and session._crypto._pending() is None
        await session._outbound._finish_pending()
        assert not requests and not session.poisoned
    finally:
        release.set()
        await asyncio.gather(sharing, return_exceptions=True)
        await session.close()
        await nio_client.close()
    reopened = open_session(tmp_path)
    try:
        assert reopened._crypto._pending() is None
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_invalidation_during_group_http_prevents_completion(tmp_path):
    nio_client = client()
    replacement = None

    async def send(_):
        nonlocal replacement
        nio_client.invalidate_outbound_session(ROOM)
        replacement = nio_client.olm.outbound_group_sessions.get(ROOM)
        return web.json_response({})

    async with homeserver(None, membership=send) as (url, _):
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        with session._store.transaction():
            publish_account(nio_client.olm)
            _, device = queue_dummy(nio_client.olm)
            nio_client.olm.outgoing_to_device_messages.clear()
            nio_client.verify_device(device)
            session._crypto.capture()
        room = MatrixRoom(ROOM, USER, encrypted=True)
        room.add_member(USER, "Alice", None)
        room.members_synced = True
        nio_client.rooms[ROOM] = room
        try:
            with pytest.raises(LocalProtocolError, match="changed while sharing"):
                await nio_client.share_group_session(ROOM)
            assert replacement is None
            assert session._crypto._pending() is None
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_public_key_calls_retain_requests_before_http(tmp_path):
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def server():
        async def handle(request):
            pending = session._crypto._pending()[0]
            assert not session._store.database.in_transaction()
            assert pending.path == request.path
            assert json.loads(pending.body) == await request.json()
            if pending.kind == "upload":
                return web.json_response(
                    {"one_time_key_counts": {"signed_curve25519": 50}}
                )
            if pending.kind == "query":
                return web.json_response({"device_keys": {USER: {}}})
            if pending.kind == "claim":
                return web.json_response({"one_time_keys": {}})
            return web.json_response({})

        app = web.Application()
        app.router.add_route("*", "/{path:.*}", handle)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        try:
            yield f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"
        finally:
            await runner.cleanup()

    async with server() as url:
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        try:
            await nio_client.keys_upload()
            nio_client.olm.users_for_key_query.add(USER)
            await nio_client.keys_query()
            await nio_client.keys_claim({USER: ["OTHER"]})
            with session._store.transaction():
                _, device = queue_dummy(nio_client.olm)
                nio_client.olm.outgoing_to_device_messages.clear()
                session._crypto.capture()
            event = missing_event(nio_client.olm, device)
            result = await nio_client.request_room_key(event)
            assert result.session_id == event.session_id
        finally:
            await session.close()
            await nio_client.close()
    session = open_session(tmp_path)
    try:
        assert session.client.olm.account.shared
        assert session.client.olm.users_for_key_query == set()
        assert session.client.outgoing_key_requests[event.session_id].room_id == ROOM
    finally:
        await session.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "existing_session,claim_available", [(False, True), (False, False), (True, True)]
)
async def test_approval_wakes_idle_long_poll_to_send_key(
    tmp_path, existing_session, claim_available
):
    from nio.api import Api
    from nio.crypto import OlmAccount, OlmDevice

    polling = asyncio.Event()
    release = asyncio.Event()
    sent = asyncio.Event()
    claims = 0

    async def sync(_):
        polling.set()
        await release.wait()
        return web.json_response({"next_batch": "s2"})

    async def send(request):
        nonlocal claims
        if request.path.endswith("/keys/claim"):
            claims += 1
            if not claim_available:
                return web.json_response({"one_time_keys": {}})
            key_id, key = next(iter(peer.one_time_keys["curve25519"].items()))
            signed = {"key": key}
            signed["signatures"] = {
                USER: {"ed25519:OTHER": peer.sign(Api.to_canonical_json(signed))}
            }
            return web.json_response(
                {
                    "one_time_keys": {
                        USER: {"OTHER": {f"signed_curve25519:{key_id}": signed}}
                    }
                }
            )
        sent.set()
        return web.json_response({})

    async with homeserver(sync, membership=send) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        with session._store.transaction():
            publish_account(nio_client.olm)
            if existing_session:
                peer, device = queue_dummy(nio_client.olm)
            else:
                peer = OlmAccount()
                peer.generate_one_time_keys(1)
                device = OlmDevice(USER, "OTHER", peer.identity_keys)
                nio_client.olm.device_store.add(device)
                nio_client.store.save_device_keys({USER: {"OTHER": device}})
            nio_client.olm.outgoing_to_device_messages.clear()
            request, _ = room_key_request(nio_client.olm)
            session._crypto.capture()
        await session._accept_response(
            json.dumps(
                {"next_batch": "s1", "to_device": {"events": [request.source]}}
            ).encode()
        )
        task = asyncio.create_task(session.run())
        try:
            await drain_sync(session)
            async with asyncio.timeout(2):
                await polling.wait()
            polling.clear()
            nio_client.verify_device(device)
            assert nio_client.continue_key_share(request)
            async with asyncio.timeout(1):
                if claim_available:
                    await sent.wait()
                else:
                    await polling.wait()
                    assert not sent.is_set()
                    assert claims == 1
            await session.quiesce()
            await task
        finally:
            release.set()
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("revoke", ["blacklist", "membership", "rotation"])
async def test_cached_only_recipient_revocation_invalidates_group(tmp_path, revoke):
    recipient = "@peer:example.org"

    async def http(request):
        if request.path.endswith("/joined_members"):
            return web.json_response(
                {"joined": {recipient: {"display_name": "Alice", "avatar_url": None}}}
            )
        return web.json_response({})

    rotated = Olm(recipient, "OTHER", SqliteMemoryStore(recipient, "OTHER"))
    rotated_keys = rotated.share_keys()["device_keys"]

    async def query(_request):
        return web.json_response(
            {"device_keys": {recipient: {"OTHER": rotated_keys}}, "failures": {}}
        )

    async with homeserver(None, membership=http, query=query) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        nio_client.config = replace(nio_client.config, replace_rotated_device_keys=True)
        session = open_session(tmp_path, nio_client)
        with session._store.transaction():
            publish_account(nio_client.olm)
            _, device = queue_dummy(nio_client.olm, user_id=recipient)
            nio_client.olm.outgoing_to_device_messages.clear()
            nio_client.verify_device(device)
            session._crypto.capture()
        room = MatrixRoom(ROOM, USER, encrypted=True)
        room.add_member("@old:example.org", "Old", None)
        nio_client.rooms[ROOM] = room
        try:
            await nio_client.share_group_session(ROOM)
            assert nio_client.olm.outbound_group_sessions[ROOM].shared
            assert recipient not in room.users
            if revoke == "blacklist":
                assert nio_client.blacklist_device(device)
            elif revoke == "rotation":
                nio_client.olm.users_for_key_query.add(recipient)
                response = await nio_client.keys_query()
                assert "OTHER" in response.changed[recipient]
                current = nio_client.device_store[recipient]["OTHER"]
                assert current.ed25519 == rotated_keys["keys"]["ed25519:OTHER"]
                assert current.trust_state is TrustState.unset
            else:
                # Cached current recipient is absent from the historical projection.
                # Ordinary remove_member therefore reports no local change.
                await session._accept_response(
                    json.dumps(
                        {
                            "next_batch": "s1",
                            "rooms": {
                                "join": {
                                    ROOM: {
                                        "timeline": {
                                            "events": [
                                                {
                                                    "type": "m.room.member",
                                                    "state_key": recipient,
                                                    "sender": recipient,
                                                    "event_id": "$departure",
                                                    "origin_server_ts": 1,
                                                    "content": {"membership": "leave"},
                                                }
                                            ]
                                        }
                                    }
                                }
                            },
                        }
                    ).encode()
                )
            assert ROOM not in nio_client.olm.outbound_group_sessions
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("restart", [False, True])
async def test_sync_device_change_queries_cached_recipient_after_successful_query(
    tmp_path, restart
):
    recipient = "@peer:example.org"
    unrelated = "@untracked:example.org"
    source = asyncio.Queue()
    queried = []
    rotated = Olm(recipient, "OTHER", SqliteMemoryStore(recipient, "OTHER"))
    rotated_keys = rotated.share_keys()["device_keys"]
    current_keys = None

    async def sync(request):
        return web.Response(body=await source.get())

    async def query(request):
        users = (await request.json())["device_keys"]
        queried.append(set(users))
        return web.json_response(
            {
                "device_keys": {
                    user: {"OTHER": current_keys} if user == recipient else {}
                    for user in users
                },
                "failures": {},
            }
        )

    async def http(request):
        if request.path.endswith("/joined_members"):
            return web.json_response(
                {"joined": {recipient: {"display_name": "Peer", "avatar_url": None}}}
            )
        if request.path.endswith("/keys/claim"):
            keys = rotated.share_keys()["one_time_keys"]
            key_id = next(iter(keys))
            return web.json_response(
                {
                    "one_time_keys": {recipient: {"OTHER": {key_id: keys[key_id]}}},
                    "failures": {},
                }
            )
        return web.json_response({})

    async with homeserver(sync, query=query, membership=http) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        nio_client.config = replace(nio_client.config, replace_rotated_device_keys=True)
        session = open_session(tmp_path, nio_client)
        with session._store.transaction():
            publish_account(nio_client.olm)
            peer, device = queue_dummy(nio_client.olm, user_id=recipient)
            nio_client.olm.outgoing_to_device_messages.clear()
            old = Olm(recipient, "OTHER", SqliteMemoryStore(recipient, "OTHER"))
            old.account = peer
            current_keys = old.share_keys()["device_keys"]
            room = MatrixRoom(ROOM, USER, encrypted=True)
            room.add_member("@old:example.org", "Old", None)
            nio_client.rooms[ROOM] = room
            session._metadata[ROOM] = {
                "membership": "join",
                "membership_epoch": 0,
                "baseline": True,
            }
            session._save_rooms({ROOM: room}, {(ROOM, "@old:example.org")})
            session._crypto.capture()
        await nio_client.joined_members(ROOM)
        await nio_client.keys_query()
        assert queried == [{recipient}]
        assert not nio_client.olm.users_for_key_query
        assert recipient in nio_client.olm.tracked_users
        nio_client.verify_device(device)
        await nio_client.share_group_session(ROOM)
        assert nio_client.olm.outbound_group_sessions[ROOM].shared
        assert recipient not in room.users
        if restart:
            await session.close()
            await nio_client.close()
            nio_client = client()
            nio_client.homeserver = url
            nio_client.config = replace(
                nio_client.config, replace_rotated_device_keys=True
            )
            session = open_session(tmp_path, nio_client)
            assert not session._outbound.member_cache
            assert not nio_client.olm.outbound_group_sessions
            assert recipient not in nio_client.rooms[ROOM].users
        current_keys = rotated_keys
        runner = asyncio.create_task(session.run())
        try:
            await source.put(
                json.dumps(
                    {
                        "next_batch": "changed",
                        "device_lists": {"changed": [recipient, unrelated], "left": []},
                    }
                ).encode()
            )
            await drain_sync(session)
            assert queried == [{recipient}, {recipient}]
            current = nio_client.device_store[recipient]["OTHER"]
            assert current.ed25519 == rotated_keys["keys"]["ed25519:OTHER"]
            assert current.trust_state is TrustState.unset
            assert ROOM not in nio_client.olm.outbound_group_sessions
            with pytest.raises(OlmUnverifiedDeviceError):
                await nio_client.share_group_session(ROOM)
            await session.quiesce()
            await runner
        finally:
            source.put_nowait(b'{"next_batch":"shutdown"}')
            await session.close()
            await nio_client.close()
            await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("send", [False, True], ids=["room_encrypt", "room_send"])
async def test_room_encryption_runs_on_loop_but_commit_does_not(
    tmp_path, monkeypatch, send
):
    sent = []

    async def http(request):
        assert "/send/m.room.encrypted/" in request.path
        sent.append(await request.json())
        return web.json_response({"event_id": "$sent"})

    async with homeserver(None, membership=http) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        store = session._store
        room = MatrixRoom(ROOM, USER, encrypted=True)
        room.members_synced = True
        nio_client.rooms[ROOM] = room
        with store.transaction():
            nio_client.olm.create_outbound_group_session(ROOM)
            group = nio_client.olm.outbound_group_sessions[ROOM]
            group.shared = True
        encrypt = nio_client.olm.group_encrypt
        loop_tid = threading.get_native_id()
        body_threads = []

        def observe(*args, **kwargs):
            assert store._transaction_depth == 1
            body_threads.append(threading.get_native_id())
            return encrypt(*args, **kwargs)

        operation = nio_client.room_send if send else nio_client.room_encrypt

        def reject(*args, **kwargs):
            raise EncryptionError("pre-mutation validation")

        with monkeypatch.context() as validation:
            validation.setattr(nio_client.olm, "group_encrypt", reject)
            with pytest.raises(EncryptionError, match="pre-mutation"):
                await operation(ROOM, "m.room.message", {"body": "hello"})
        with pytest.raises(TypeError, match="not JSON serializable"):
            await operation(ROOM, "m.room.message", {"body": object()})
        assert group.message_index == 0
        assert not session.poisoned and not store.database.in_transaction() and not sent

        monkeypatch.setattr(nio_client.olm, "group_encrypt", observe)
        started, release, calls = held_commit(monkeypatch, store)
        task = asyncio.create_task(operation(ROOM, "m.room.message", {"body": "hello"}))
        try:
            assert await asyncio.to_thread(started.wait, 5)
            await asyncio.sleep(0.01)
            assert body_threads == [loop_tid]
            assert not sent and not task.done()
            assert calls == [store._writer._thread]
            release.set()
            result = await task
            content = sent[0] if send else result
            assert content["algorithm"] == "m.megolm.v1.aes-sha2"

            def fail_after_encrypt(*args, **kwargs):
                encrypt(*args, **kwargs)
                raise TypeError("after encryption")

            monkeypatch.setattr(nio_client.olm, "group_encrypt", fail_after_encrypt)
            options = {} if send else {"count_toward_rotation": False}
            with pytest.raises(TypeError, match="after encryption"):
                await operation(ROOM, "m.room.message", {"body": "hello"}, **options)
            assert group.message_index == 2 and session.poisoned
        finally:
            release.set()
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("operation", "change"),
    [
        ("room_send", "blacklist"),
        ("room_send", "room"),
        ("room_send", "close"),
        ("room_send", "replace"),
        ("room_encrypt", "blacklist"),
        ("room_encrypt", "room"),
    ],
)
async def test_room_encryption_rechecks_room_group_and_send_session_after_commit(
    tmp_path, monkeypatch, operation, change
):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    store = session._store
    peer = "@peer:example.org"
    room = MatrixRoom(ROOM, USER, encrypted=True)
    room.members_synced = True
    room.add_member(peer, None, None)
    nio_client.rooms[ROOM] = room
    with store.transaction():
        _, device = queue_dummy(nio_client.olm, user_id=peer)
        nio_client.olm.create_outbound_group_session(ROOM)
        group = nio_client.olm.outbound_group_sessions[ROOM]
        group.shared = True
        group.users_shared_with.add((peer, device.id))

    attempts = []

    async def request(*args, **kwargs):
        attempts.append(args)
        pytest.fail("the invalidated send reached HTTP")

    monkeypatch.setattr(ClientSession, "request", request)
    started, release, _ = held_commit(monkeypatch, store)
    encrypting = asyncio.create_task(
        getattr(nio_client, operation)(ROOM, "m.room.message", {"body": "hello"})
    )
    original = None
    try:
        assert await asyncio.to_thread(started.wait, 5)
        assert group.message_index == 1
        original = nio_client.client_session
        if change == "blacklist":
            release.set()
            # The synchronous trust change settles the commit without giving
            # encryption a chance to resume before invalidation.
            assert nio_client.blacklist_device(device)
            assert ROOM not in nio_client.olm.outbound_group_sessions
        elif change == "room":
            nio_client.rooms[ROOM] = MatrixRoom(ROOM, USER, encrypted=True)
        elif change == "close":
            await nio_client.close()
        else:
            nio_client.client_session = ClientSession()
        current = nio_client.client_session
        release.set()
        error = (
            RoomRecipientsChangedError
            if change in ("blacklist", "room")
            else LocalProtocolError
        )
        with pytest.raises(error):
            await encrypting
        assert nio_client.client_session is current
        assert not attempts and not session.poisoned
    finally:
        release.set()
        await asyncio.gather(encrypting, return_exceptions=True)
        await session.close()
        await nio_client.close()
        if original is not None:
            await original.close()
