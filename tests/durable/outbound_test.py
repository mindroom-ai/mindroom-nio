"""Public crypto operations retain facts before HTTP and survive restart."""

import asyncio
import json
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
    LocalProtocolError,
    MembersSyncError,
    OlmUnverifiedDeviceError,
    RoomRecipientsChangedError,
)
from nio.responses import (
    JoinedMembersError,
    KeysQueryResponse,
    RoomSendResponse,
    ToDeviceResponse,
)
from nio.rooms import MatrixRoom

from .client_test import ROOM, USER, client, open_session
from .crypto_test import missing_event, publish_account, queue_dummy, room_key_request
from .pinned_transport_test import (
    PEER,
    notice,
    query_body,
    saved_session,
    seed_session,
    transport_client,
)
from .pinned_transport_test import peer as peer
from .runner_test import drain_sync, empty_json_response, homeserver
from .sliding_test import settings
from .store_test import fail_commit, held_commit, trace


def seed_shareable_room(session, *, display_name=None):
    nio_client = session.client
    with session._store.transaction():
        publish_account(nio_client.olm)
        peer, device = queue_dummy(nio_client.olm)
        nio_client.olm.outgoing_to_device_messages.clear()
        nio_client.verify_device(device)
        session._crypto.capture()
    room = MatrixRoom(ROOM, USER, encrypted=True)
    room.add_member(USER, display_name, None)
    room.members_synced = True
    nio_client.rooms[ROOM] = room
    return peer, device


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
@pytest.mark.parametrize("http_state", ["unbound", "bound", "closing"])
async def test_close_during_to_device_retention_commit(
    tmp_path, monkeypatch, http_state
):
    async with homeserver(None, membership=empty_json_response) as (url, requests):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        if http_state != "unbound":
            nio_client.client_session = ClientSession()
        original_http = nio_client.client_session
        closing = None
        close_entered, close_release = asyncio.Event(), asyncio.Event()
        close_http = ClientSession.close

        async def pause_close(http):
            close_entered.set()
            await close_release.wait()
            await close_http(http)

        message = ToDeviceMessage("org.example.notice", USER, "OTHER", {"value": 1})
        started, release, _ = held_commit(monkeypatch, session._store)
        sending = asyncio.create_task(nio_client.to_device(message, "retained-send"))
        try:
            assert await asyncio.to_thread(started.wait, 5)
            if http_state == "closing":
                monkeypatch.setattr(ClientSession, "close", pause_close)
                closing = asyncio.create_task(nio_client.close())
                await asyncio.wait_for(close_entered.wait(), 5)
            else:
                await nio_client.close()
            release.set()
            with pytest.raises(LocalProtocolError, match="closed before the request"):
                await asyncio.wait_for(sending, 5)
            assert not requests
            assert nio_client.client_session is (
                original_http if http_state == "closing" else None
            )
            pending, _ = session._crypto._load_pending()
            assert pending and pending[0].request_id == "retained-send"
        finally:
            release.set()
            close_release.set()
            if closing is not None:
                await closing
            await asyncio.gather(sending, return_exceptions=True)
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_close_during_queued_to_device_sends(tmp_path, monkeypatch):
    async with homeserver(None, membership=empty_json_response) as (url, requests):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        first = ToDeviceMessage("org.example.notice", USER, "OTHER", {"value": 1})
        second = ToDeviceMessage("org.example.notice", USER, "OTHER", {"value": 2})
        nio_client.outgoing_to_device_messages.extend((first, second))

        second_started = asyncio.Event()
        children = []
        to_device = nio_client.to_device

        async def track_send(message):
            children.append(asyncio.current_task())
            if message is second:
                second_started.set()
            return await to_device(message)

        monkeypatch.setattr(nio_client, "to_device", track_send)
        started, release, _ = held_commit(monkeypatch, session._store)
        sending = asyncio.create_task(nio_client.send_to_device_messages())
        try:
            assert await asyncio.to_thread(started.wait, 5)
            await asyncio.wait_for(second_started.wait(), 5)
            await nio_client.close()
            release.set()
            with pytest.raises(LocalProtocolError, match="closed before the request"):
                await asyncio.wait_for(sending, 5)
            # gather() raises for the first failure without waiting for its sibling.
            results = await asyncio.wait_for(
                asyncio.gather(*children, return_exceptions=True), 5
            )
            assert len(results) == 2
            assert all(
                isinstance(result, LocalProtocolError)
                and "closed before the request" in str(result)
                for result in results
            )
            assert not requests
            assert nio_client.client_session is None
            pending, _ = session._crypto._load_pending()
            assert pending and json.loads(pending[0].body) == {
                "messages": {USER: {"OTHER": {"value": 1}}}
            }
        finally:
            release.set()
            await asyncio.gather(sending, return_exceptions=True)
            await asyncio.gather(*children, return_exceptions=True)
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

        try:
            with monkeypatch.context() as commit_failure:
                fail_commit(
                    commit_failure,
                    session._store,
                    RuntimeError("injected commit failure"),
                )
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

    with monkeypatch.context() as commit_failure:
        fail_commit(
            commit_failure, session._store, RuntimeError("injected commit failure")
        )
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
async def test_public_members_http_does_not_block_other_room_or_encrypted_send(
    tmp_path, peer
):
    peer_olm, keys = peer
    invite_lookup, release = asyncio.Event(), asyncio.Event()
    other_room = "!other:example.org"

    async def invites(_):
        invite_lookup.set()
        await release.wait()
        return web.json_response({"chunk": []})

    async def query(_):
        return web.json_response(query_body(keys))

    async def http(request):
        if request.path.endswith("/joined_members"):
            user = PEER if other_room in request.path else USER
            return web.json_response({"joined": {user: {}}})
        assert "/sendToDevice/m.room.encrypted/" in request.path
        assert set((await request.json())["messages"]) == {PEER}
        return web.json_response({})

    async with homeserver(None, query=query, membership=http, invites=invites) as (
        url,
        _,
    ):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, config=settings())
        await seed_session(nio_client, session, keys)
        nio_client.rooms[ROOM] = MatrixRoom(ROOM, USER, encrypted=True)
        reading = None
        try:
            async with asyncio.timeout(3):
                async with session._crypto_lock:
                    reading = asyncio.create_task(nio_client.joined_members(ROOM))
                    await invite_lookup.wait()
                other = await nio_client.joined_members(other_room)
                assert {member.user_id for member in other.members} == {PEER}
                sent = await nio_client.encrypted_to_device(
                    notice(),
                    recipient_ed25519=peer_olm.account.identity_keys["ed25519"],
                    tx_id="reply",
                )
                assert isinstance(sent, ToDeviceResponse)
                assert not reading.done()
                async with session._crypto_lock:
                    release.set()
                    assert {member.user_id for member in (await reading).members} == {
                        USER
                    }
        finally:
            release.set()
            if reading is not None:
                await asyncio.gather(reading, return_exceptions=True)
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("close_durable", [True, False], ids=["durable", "client"])
async def test_close_does_not_wait_on_public_member_read(tmp_path, close_durable):
    started, release = asyncio.Event(), asyncio.Event()

    async def members(_):
        started.set()
        await release.wait()
        return web.json_response({"joined": {USER: {}}})

    async with homeserver(None, membership=members) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        reading = asyncio.create_task(nio_client.joined_members(ROOM))
        try:
            async with asyncio.timeout(3):
                await started.wait()
                if close_durable:
                    await session.close()
                    message = "durable sync session is poisoned"
                else:
                    await nio_client.close()
                    message = "client was closed before the request was sent"
                assert not reading.done()
                release.set()
                with pytest.raises(LocalProtocolError, match=message):
                    await reading
        finally:
            release.set()
            await asyncio.gather(reading, return_exceptions=True)
            await session.close()
            await nio_client.close()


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
        peer, device = seed_shareable_room(session, display_name="Alice")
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
async def test_close_during_room_send_group_share_retention_commit(
    tmp_path, monkeypatch
):
    async with homeserver(None, membership=empty_json_response) as (url, requests):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        _, device = seed_shareable_room(session)
        started, release, _ = held_commit(monkeypatch, session._store)
        sending = asyncio.create_task(
            nio_client.room_send(ROOM, "m.room.message", {"body": "hello"})
        )
        try:
            assert await asyncio.to_thread(started.wait, 5)
            await nio_client.close()
            release.set()
            with pytest.raises(LocalProtocolError):
                await asyncio.wait_for(sending, 5)
            assert not requests
            assert nio_client.client_session is None
            pending, _ = session._crypto._load_pending()
            assert pending and "/sendToDevice/m.room.encrypted/" in pending[0].path
            assert device.id in json.loads(pending[0].body)["messages"][USER]
        finally:
            release.set()
            await asyncio.gather(sending, return_exceptions=True)
            await session.close()
            await nio_client.close()


async def cancel_before_http(task):
    assert not task.done()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
@pytest.mark.parametrize("resume", [None, "maintain", "_finish_pending", "close"])
async def test_blacklist_during_group_chunk_commit_discards_the_unsent_request(
    tmp_path, monkeypatch, resume
):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    store = session._store
    _, device = seed_shareable_room(session)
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
        # Blacklist waits for the writer, but doesn't yield to the share task.
        release.set()
        assert nio_client.blacklist_device(device)
        assert ROOM not in nio_client.olm.outbound_group_sessions
        if resume is None:
            with pytest.raises(RoomRecipientsChangedError):
                await sharing
            assert not requests and session._crypto._pending() is None
            await session._outbound._finish_pending()
        else:
            await cancel_before_http(sharing)
            if resume != "close":
                await getattr(session._outbound, resume)()
        if resume != "close":
            assert session._crypto._pending() is None
        assert not requests and not session.poisoned
    finally:
        release.set()
        await asyncio.gather(sharing, return_exceptions=True)
        await session.close()
        await nio_client.close()
    reopened = open_session(tmp_path)
    try:
        monkeypatch.setattr(reopened._transport, "request", request)
        assert reopened._crypto._pending() is None
        await reopened._outbound.maintain()
        assert not requests
    finally:
        await reopened.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "resume", [None, "maintain", "_finish_pending", "close", "public_send", "snapshot"]
)
async def test_blacklist_during_pinned_send_commit_discards_the_unsent_request(
    tmp_path, monkeypatch, peer, resume
):
    peer_olm, keys = peer

    async def query(_):
        return KeysQueryResponse.from_dict(query_body(keys))

    async with homeserver(None, membership=empty_json_response) as (url, requests):
        async with transport_client(tmp_path, url, True) as (nio_client, session):
            await seed_session(nio_client, session, keys)
            with session._store.transaction():
                publish_account(nio_client.olm)
            device = nio_client.olm.device_store[PEER]["OTHER"]
            before = saved_session(session)
            monkeypatch.setattr(session._outbound, "_keys_query", query)
            started, release, _ = held_commit(monkeypatch, session._store)
            sending = asyncio.create_task(
                nio_client.encrypted_to_device(
                    notice(),
                    recipient_ed25519=peer_olm.account.identity_keys["ed25519"],
                )
            )
            try:
                assert await asyncio.to_thread(started.wait, 5)
                # Blacklist waits for the writer, but doesn't yield to the send task.
                release.set()
                assert nio_client.blacklist_device(device)
                if resume is None:
                    with pytest.raises(
                        LocalProtocolError, match="unavailable or blocked"
                    ):
                        await asyncio.wait_for(sending, 5)
                else:
                    await cancel_before_http(sending)
                    if resume == "public_send":
                        with pytest.raises(
                            LocalProtocolError, match="unavailable or blocked"
                        ):
                            await nio_client.send_to_device_messages()
                    elif resume == "snapshot":
                        # Queue maintenance first, then a send holding its own
                        # reference to the still-queued ciphertext.
                        async with session._crypto_lock:
                            maintaining = asyncio.create_task(
                                session._outbound.maintain()
                            )
                            await asyncio.sleep(0)
                            (message,) = nio_client.outgoing_to_device_messages
                            stale_send = asyncio.create_task(
                                nio_client.to_device(message)
                            )
                            await asyncio.sleep(0)
                        await maintaining
                        with pytest.raises(
                            LocalProtocolError, match="discarded before sending"
                        ):
                            await stale_send
                    elif resume != "close":
                        await getattr(session._outbound, resume)()
                assert not requests and not session.poisoned
                if resume != "close":
                    assert session._crypto._pending() is None
                    assert not nio_client.outgoing_to_device_messages
                committed = saved_session(session)
                assert committed != before
            finally:
                release.set()
                await asyncio.gather(sending, return_exceptions=True)

        async with transport_client(tmp_path, url, True) as (nio_client, reopened):
            assert reopened._crypto._pending() is None
            assert not nio_client.outgoing_to_device_messages
            assert saved_session(reopened) == committed
            await reopened._outbound._finish_pending()
            await reopened._outbound.maintain()
            assert not requests and not reopened.poisoned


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
        seed_shareable_room(session, display_name="Alice")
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
async def test_sync_device_change_during_query_stays_dirty_after_reopen(
    tmp_path, monkeypatch, peer
):
    _, keys = peer

    async def query(request):
        assert (await request.json())["device_keys"] == {PEER: []}
        assert PEER not in nio_client.olm.users_for_key_query
        await session._accept_response(
            json.dumps(
                {
                    "next_batch": "changed",
                    "device_lists": {"changed": [PEER], "left": []},
                }
            ).encode()
        )
        assert PEER in nio_client.olm.users_for_key_query
        return web.json_response(query_body(keys))

    async with homeserver(None, query=query) as (url, _):
        async with transport_client(tmp_path, url, True) as (nio_client, session):
            olm = nio_client.olm
            with session._store.transaction():
                nio_client._handle_olm_response(
                    KeysQueryResponse.from_dict(query_body(keys))
                )
                olm.users_for_key_query.add(PEER)
                session._crypto.capture()

            handle_query = olm._handle_key_query

            def consume_queried_users(response):
                handle_query(response)
                # Olm currently leaves dirty users alone for scoped queries.
                # Exercise the durable owner's guarantee even if Olm clears them.
                olm.users_for_key_query.difference_update(response.device_keys)

            monkeypatch.setattr(olm, "_handle_key_query", consume_queried_users)
            response = await nio_client.keys_query()
            assert PEER in response.device_keys
            assert olm.users_for_key_query == {PEER}

        async with transport_client(tmp_path, url, True) as (nio_client, _):
            assert nio_client.olm.users_for_key_query == {PEER}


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
        if "/send/" in request.path:
            return web.json_response({"event_id": "$sent"})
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
        assert ROOM not in session._outbound.member_cache
        assert not queried and not nio_client.olm.users_for_key_query
        nio_client.verify_device(device)
        assert isinstance(
            await nio_client.room_send(ROOM, "m.room.message", {"body": "first"}),
            RoomSendResponse,
        )
        assert queried == [{recipient}]
        assert not nio_client.olm.users_for_key_query
        assert recipient in nio_client.olm.tracked_users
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
async def test_shared_room_encryption_needs_no_sqlite_commit(tmp_path, send):
    sent = []

    async def http(request):
        assert "/send/m.room.encrypted/" in request.path
        sent.append(await request.json())
        return web.json_response({"event_id": "$sent"})

    async with homeserver(None, membership=http) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        try:
            room = MatrixRoom(ROOM, USER, encrypted=True)
            room.members_synced = True
            nio_client.rooms[ROOM] = room
            nio_client.olm.create_outbound_group_session(ROOM)
            group = nio_client.olm.outbound_group_sessions[ROOM]
            group.shared = True

            sql = trace(session._store)
            operation = nio_client.room_send if send else nio_client.room_encrypt
            with pytest.raises(TypeError, match="not JSON serializable"):
                await operation(ROOM, "m.room.message", {"body": object()})
            assert group.message_index == 0 and not sent and not session.poisoned

            result = await operation(ROOM, "m.room.message", {"body": "hello"})
            assert not any(stmt.startswith(("BEGIN", "COMMIT")) for stmt in sql)
            assert len(sent) == int(send)
            content = sent[0] if send else result
            assert content["algorithm"] == "m.megolm.v1.aes-sha2"
            assert content["session_id"] == group.id and group.message_index == 1
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["room_send", "room_encrypt"])
@pytest.mark.parametrize("change", ["room", "cache", "unencrypted", "close", "replace"])
async def test_room_encryption_revalidates_after_recipient_lookup(
    tmp_path, monkeypatch, operation, change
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
        room = MatrixRoom(ROOM, USER, encrypted=True)
        nio_client.rooms[ROOM] = room
        session._metadata[ROOM] = {"membership": "join", "baseline": True}
        nio_client.olm.create_outbound_group_session(ROOM, shared_history=True)
        original_group = nio_client.olm.outbound_group_sessions[ROOM]
        original_group.shared = True
        session._outbound.member_cache[ROOM] = []
        entered, release = asyncio.Event(), asyncio.Event()
        lookups = []

        async def ensure_members(room_id):
            assert room_id == ROOM
            lookups.append(nio_client.rooms[ROOM])
            entered.set()
            await release.wait()

        monkeypatch.setattr(session._outbound, "ensure_members", ensure_members)
        encrypting = asyncio.create_task(
            getattr(nio_client, operation)(ROOM, "m.room.message", {"body": "hello"})
        )
        original_http = None
        try:
            await asyncio.wait_for(entered.wait(), 5)
            original_http = nio_client.client_session
            if change == "room":
                replacement_room = MatrixRoom(ROOM, USER, encrypted=True)
                nio_client.rooms[ROOM] = replacement_room
                nio_client.olm.create_outbound_group_session(ROOM, shared_history=True)
                replacement_group = nio_client.olm.outbound_group_sessions[ROOM]
                replacement_group.shared = True
            elif change == "cache":
                session._outbound.member_cache.pop(ROOM)
            elif change == "unencrypted":
                room.encrypted = False
            elif change == "close":
                await nio_client.close()
            else:
                nio_client.client_session = ClientSession()
            current_http = nio_client.client_session
            release.set()
            if change == "room":
                result = await asyncio.wait_for(encrypting, 5)
                content = sent[0] if operation == "room_send" else result
                assert content["session_id"] == replacement_group.id
                assert lookups == [room, replacement_room]
            else:
                error = (
                    RoomRecipientsChangedError
                    if change == "cache"
                    else LocalProtocolError
                )
                with pytest.raises(error):
                    await asyncio.wait_for(encrypting, 5)
                assert not sent
                assert len(lookups) == (2 if change == "cache" else 1)
            assert nio_client.client_session is current_http
            assert original_group.message_index == 0 and not session.poisoned
        finally:
            release.set()
            await asyncio.gather(encrypting, return_exceptions=True)
            await session.close()
            await nio_client.close()
            if original_http is not None:
                await original_http.close()
