"""Disposal, shutdown and malformed state preserve durable boundaries."""

import asyncio
import json
import logging
from copy import deepcopy
from uuid import uuid4

import pytest
from aiohttp import web

from nio import BadEvent, MegolmEvent, TimelineEventProvenance
from nio.durable import DurableSyncConfig
from nio.durable.codec import restore_event
from nio.durable.model import RecordKind
from nio.exceptions import LocalProtocolError

from .client_test import ROOM, USER, client, open_session, response
from .crypto_test import missing_event, publish_account, queue_dummy
from .recovery_test import baseline, member, message
from .store_test import fail_commit
from .runner_test import drain_sync, held_polls, homeserver
from .sliding_test import settings, settle, window


@pytest.mark.asyncio
@pytest.mark.parametrize("sliding", [False, True])
async def test_encrypted_room_save_rolls_back_with_durable_preparation(
    tmp_path, monkeypatch, sliding
):
    config = settings() if sliding else None
    session = open_session(tmp_path, config=config)
    root = json.loads(window() if sliding else response(messages=0))
    encryption = {
        "type": "m.room.encryption",
        "state_key": "",
        "sender": USER,
        "event_id": "$encryption",
        "origin_server_ts": 1,
        "content": {"algorithm": "m.megolm.v1.aes-sha2"},
    }
    state = (
        root["rooms"][ROOM]["required_state"]
        if sliding
        else root["rooms"]["join"][ROOM]["state"]["events"]
    )
    state.append(encryption)
    body = json.dumps(root).encode()

    def fail_projection(*args, **kwargs):
        assert ROOM in session.client.store.load_encrypted_rooms()
        raise RuntimeError("projection failure after encryption")

    monkeypatch.setattr(session, "_save_rooms", fail_projection)
    try:
        with pytest.raises(RuntimeError, match="projection failure after encryption"):
            await session._accept_response(body)
    finally:
        await session.close()
    reopened = open_session(tmp_path, config=config)
    try:
        assert ROOM not in reopened.client.store.load_encrypted_rooms()
        assert reopened.cursor is None
        assert await reopened.next_batch() is None
        assert reopened._store.input is None
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_clean_close_disposes_client_without_poisoning_session(tmp_path):
    session = open_session(tmp_path)
    try:
        assert session.client.disposed is False
        assert session.closing is False
        assert session.closed is False
        assert session.poisoned is False
    finally:
        await session.close()
    assert session.client.disposed is True
    assert session.closed is True
    assert session.poisoned is False


@pytest.mark.asyncio
async def test_close_releases_store_before_reporting_closed(tmp_path):
    session = open_session(tmp_path)
    started = asyncio.Event()

    async def run():
        started.set()
        try:
            await session.run()
        finally:
            # close() is awaiting this task and must still hold the store lease.
            assert session.closed is False
            assert session.closing is True
            assert session.client.disposed is False
            with pytest.raises(
                LocalProtocolError, match="^durable sync session is closed$"
            ):
                await session.next_batch()
            with pytest.raises(LocalProtocolError, match="lease is already held"):
                other = open_session(tmp_path)
                await other.close()

    try:
        # Leave a batch unacknowledged so the runner waits without polling HTTP.
        await session._accept_response(response())
        runner = asyncio.create_task(run())
        async with asyncio.timeout(5):
            await started.wait()
            await session.close()
        assert runner.cancelled()
        assert session.closed is True
        assert session.closing is True
        assert session.client.disposed is True
        assert session.poisoned is False
        await open_session(tmp_path).close()
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_sync_commit_failure_stays_poisoned_after_close(tmp_path, monkeypatch):
    session = open_session(tmp_path)

    try:
        fail_commit(monkeypatch, session._store, RuntimeError("sync commit failed"))
        with pytest.raises(RuntimeError, match="sync commit failed"):
            await session._accept_response(response())
        assert session.client.disposed is True
        assert session.closing is False
        assert session.closed is False
        assert session.poisoned is True
    finally:
        await session.close()
    assert session.client.disposed is True
    assert session.closed is True
    assert session.poisoned is True


@pytest.mark.asyncio
async def test_local_intent_write_failure_poisons_session(tmp_path, monkeypatch):
    async def leave(request):
        assert request.path.endswith("/leave")
        return web.json_response({})

    async with homeserver(None, membership=leave) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        save_local_intent = session._store.save_local_intent

        def fail_completion(intent, *, create=False):
            if "sequence" in intent:
                raise RuntimeError("local intent write failed")
            save_local_intent(intent, create=create)

        try:
            await baseline(session)
            monkeypatch.setattr(session._store, "save_local_intent", fail_completion)
            with pytest.raises(RuntimeError, match="local intent write failed"):
                await session.change_membership(
                    operation_id=uuid4(),
                    room_id=ROOM,
                    previous_membership="join",
                    previous_epoch=0,
                    current_membership="leave",
                )
            assert nio_client.disposed is True
            assert session.closed is False
            assert session.poisoned is True
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_external_poisoning_interrupts_sync_long_poll(tmp_path, monkeypatch):
    sync, next_poll, answers = held_polls("timeout")

    async with homeserver(sync) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(
            tmp_path, nio_client, config=DurableSyncConfig(sync_timeout_ms=30_000)
        )
        runner = asyncio.create_task(session.run())
        try:
            (await next_poll("0")).set_result(web.Response(body=response()))
            await drain_sync(session)
            await next_poll("30000")

            fail_commit(
                monkeypatch, session._store, RuntimeError("outbound commit failed")
            )
            with pytest.raises(RuntimeError, match="outbound commit failed"):
                with session._outbound.transaction():
                    pass

            with pytest.raises(LocalProtocolError, match="poisoned"):
                await asyncio.wait_for(runner, timeout=1)
            assert nio_client.disposed is True
            assert session.closed is False
            assert session.poisoned is True
        finally:
            for answer in answers:
                if not answer.done():
                    answer.set_result(web.json_response({"next_batch": "s2"}))
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["rollback", "close"])
@pytest.mark.parametrize("operation", ["encrypt", "room_encrypt", "room_send", "send"])
async def test_disposed_client_cannot_encrypt_or_send(
    tmp_path, monkeypatch, end, operation
):
    sent = []

    async def http(request):
        sent.append(await request.text())
        return web.json_response({"event_id": "$unexpected"})

    async with homeserver(None, membership=http) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        await baseline(session)
        room = nio_client.rooms[ROOM]
        room.encrypted = operation in ("encrypt", "room_encrypt")
        room.members_synced = True
        nio_client.olm.create_outbound_group_session(ROOM)
        nio_client.olm.outbound_group_sessions[ROOM].shared = True
        try:
            if end == "close":
                await session.close()
            else:
                with monkeypatch.context() as failing:
                    fail_commit(failing, session._store, RuntimeError("commit failed"))
                    with pytest.raises(RuntimeError, match="commit failed"):
                        with session._outbound.transaction():
                            room.users[USER].display_name = "uncommitted"

            with pytest.raises(LocalProtocolError, match="poisoned"):
                if operation == "encrypt":
                    nio_client.encrypt(ROOM, "m.room.message", {"body": "secret"})
                elif operation == "room_encrypt":
                    await nio_client.room_encrypt(
                        ROOM, "m.room.message", {"body": "secret"}
                    )
                elif operation == "room_send":
                    await nio_client.room_send(
                        ROOM, "m.room.message", {"body": "secret"}
                    )
                else:
                    result = await nio_client.send(
                        "PUT",
                        "/send",
                        "secret",
                        headers={"Authorization": "Bearer test-token"},
                    )
                    result.release()
            assert sent == []
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["room_send", "room_encrypt"])
async def test_disposal_during_send_preparation_prevents_later_http(
    tmp_path, operation
):
    sent = []

    async def http(request):
        sent.append(await request.text())
        return web.json_response({"event_id": "$unexpected"})

    class ShareBarrier(asyncio.Event):
        def __init__(self):
            super().__init__()
            self.waiting = asyncio.Event()

        async def wait(self):
            self.waiting.set()
            return await super().wait()

    async with homeserver(None, membership=http) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        await baseline(session)
        room = nio_client.rooms[ROOM]
        room.encrypted = room.members_synced = True
        sharing = ShareBarrier()
        nio_client.sharing_session[ROOM] = sharing
        if operation == "room_send":
            preparation = nio_client.room_send(ROOM, "m.reaction", {"body": "secret"})
        else:
            preparation = nio_client.room_encrypt(
                ROOM, "io.mindroom.live", {"body": "secret"}
            )
        task = asyncio.create_task(preparation)
        try:
            async with asyncio.timeout(5):
                await sharing.waiting.wait()
                await session.close()
                # Released as a real share releases it: popped, then set.
                nio_client.sharing_session.pop(ROOM).set()
                with pytest.raises(LocalProtocolError, match="poisoned"):
                    await task
            assert sent == []
        finally:
            nio_client.sharing_session.pop(ROOM, None)
            sharing.set()
            await asyncio.gather(task, return_exceptions=True)
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_quiesce_discards_a_completed_but_unaccepted_poll(tmp_path, monkeypatch):
    session = open_session(tmp_path)
    await baseline(session)
    with session._store.transaction():
        publish_account(session.client.olm)
        session.client.olm.users_for_key_query.clear()
        session._crypto.capture()
    poll_finished = asyncio.Event()

    async def request(method, path, *_args, **_kwargs):
        assert method == "GET" and "/sync" in path
        poll_finished.set()
        return response(token="unaccepted")

    monkeypatch.setattr(session._transport, "request", request)

    async def stop():
        await poll_finished.wait()
        assert session._poll.done()
        assert session._store.input is None
        await session.quiesce()

    stopping = asyncio.create_task(stop())
    runner = asyncio.create_task(session.run())
    try:
        async with asyncio.timeout(2):
            await stopping
            await runner
        assert session.cursor == "s1"
        assert await session.next_batch() is None
        assert session._store.input is None
    finally:
        stopping.cancel()
        await session.close()
        await asyncio.gather(stopping, runner, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("sliding", [False, True])
@pytest.mark.parametrize("location", ["state", "timeline"])
@pytest.mark.parametrize("bad", ["membership", "events", "users", "notifications"])
async def test_malformed_state_keeps_last_known_room_state(
    tmp_path, sliding, location, bad
):
    config = settings() if sliding else None
    session = open_session(tmp_path, config=config)
    power = message("$power") | {
        "type": "m.room.power_levels",
        "state_key": "",
        "content": {
            "events": {"m.room.name": 30},
            "users": {USER: 75},
            "notifications": {"room": 45},
        },
    }
    initial = json.loads(
        window("$old", state=[member("$join", "join"), power])
        if sliding
        else response()
    )
    if not sliding:
        initial["rooms"]["join"][ROOM]["state"]["events"].append(power)
    await session._accept_response(json.dumps(initial).encode())
    await settle(session)
    previous = deepcopy(session.client.rooms[ROOM].power_levels)
    event = member("$invalid", "leave")
    if bad == "membership":
        event["content"]["membership"] = "not-a-membership"
    else:
        event.update(
            type="m.room.power_levels",
            state_key="",
            content={bad: {"custom": {"not": "a level"}}},
        )
    root = json.loads(
        window("$after", pos="p2", initial=False, num_live=1, state=[])
        if sliding
        else response(token="s2", messages=0)
    )
    info = root["rooms"][ROOM] if sliding else root["rooms"]["join"][ROOM]
    timeline = info["timeline"] if sliding else info["timeline"]["events"]
    timeline[:] = [message("$after")]
    if location == "state":
        if sliding:
            info["required_state"] = [event]
        else:
            info["state"]["events"] = [event]
    else:
        timeline.insert(0, event)
        if sliding:
            info["num_live"] = 2
    try:
        await session._accept_response(json.dumps(root).encode())
        assert not session.poisoned
        assert session.cursor == ("p2" if sliding else "s2")
        room = session.client.rooms[ROOM]
        assert USER in room.users
        assert room.power_levels == previous
        records = await settle(session)
        bad_record = next(r for r in records if r.source.get("event_id") == "$invalid")
        assert isinstance(restore_event(bad_record), BadEvent)
        assert any(r.source.get("event_id") == "$after" for r in records)
    finally:
        await session.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("sliding", [False, True])
async def test_malformed_message_does_not_revoke_valid_room_state(tmp_path, sliding):
    session = open_session(tmp_path, config=settings() if sliding else None)
    await session._accept_response(window("$old") if sliding else response())
    await settle(session)
    root = json.loads(
        window("$bad", "$after", pos="p2", initial=False, num_live=2, state=[])
        if sliding
        else response(token="s2", messages=0)
    )
    info = root["rooms"][ROOM] if sliding else root["rooms"]["join"][ROOM]
    timeline = info["timeline"] if sliding else info["timeline"]["events"]
    timeline[:] = [message("$bad"), message("$after")]
    timeline[0]["content"]["body"] = []
    try:
        await session._accept_response(json.dumps(root).encode())
        records = await settle(session)
        assert (
            next(
                r
                for r in records
                if r.kind is RecordKind.TIMELINE and r.source["event_id"] == "$after"
            ).provenance
            is TimelineEventProvenance.LIVE
        )
    finally:
        await session.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("level", [logging.WARNING, logging.DEBUG])
async def test_malformed_response_diagnostics_do_not_log_payloads(
    tmp_path, caplog, level
):
    session = open_session(tmp_path)
    root = json.loads(response())
    root["rooms"]["join"][ROOM]["state"]["events"] = "payload-secret"
    try:
        with caplog.at_level(level):
            with pytest.raises(LocalProtocolError, match="malformed"):
                await session._accept_response(json.dumps(root).encode())
        assert "payload-secret" not in caplog.text
        assert "ValidationError" in caplog.text
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_leave_account_data_is_committed_and_replayed_after_restart(tmp_path):
    session = open_session(tmp_path)
    await baseline(session)
    tags = {"u.archived": {"order": 0.5}}
    account_data = {"type": "m.tag", "content": {"tags": tags}}
    body = {
        "next_batch": "s2",
        "rooms": {
            "leave": {
                ROOM: {
                    "state": {"events": []},
                    "timeline": {"events": [member("$left", "leave")]},
                    "account_data": {"events": [account_data]},
                }
            }
        },
    }
    try:
        await session._accept_response(json.dumps(body).encode())
        while batch := await session.next_batch():
            if any(r.kind is RecordKind.ROOM_ACCOUNT_DATA for r in batch.records):
                break
            await session.ack(batch)
        assert batch is not None, "left-room account data was discarded"
        assert session.cursor == "s2"
        assert ROOM not in session.client.rooms
        assert session._metadata[ROOM]["tags"] == tags
    finally:
        await session.close()
    reopened = open_session(tmp_path)
    try:
        assert await reopened.next_batch() == batch
        record = next(
            r for r in batch.records if r.kind is RecordKind.ROOM_ACCOUNT_DATA
        )
        assert record.source == account_data
        assert reopened._metadata[ROOM]["tags"] == tags
        await reopened.ack(batch)
        assert await reopened.next_batch() is None
    finally:
        await reopened.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("sliding", [False, True])
@pytest.mark.parametrize("restart", [False, True])
async def test_replayed_encrypted_callback_requests_key_for_its_room(
    tmp_path, sliding, restart
):
    sent = []

    async def http(request):
        assert "/sendToDevice/m.room_key_request/" in request.path
        sent.append(await request.json())
        return web.json_response({})

    config = settings() if sliding else None
    async with homeserver(None, membership=http) as (url, _):
        session = open_session(tmp_path, config=config)
        session.client.homeserver = url
        with session._store.transaction():
            _, device = queue_dummy(session.client.olm)
            session.client.olm.outgoing_to_device_messages.clear()
            session._crypto.capture()
        encrypted = missing_event(session.client.olm, device).source
        encrypted.pop("room_id")
        root = json.loads(window() if sliding else response(messages=0))
        info = root["rooms"][ROOM] if sliding else root["rooms"]["join"][ROOM]
        timeline = info["timeline"] if sliding else info["timeline"]["events"]
        timeline.append(encrypted)
        try:
            await session._accept_response(json.dumps(root).encode())
            if restart:
                await session.close()
                session = open_session(tmp_path, config=config)
                session.client.homeserver = url

            async def callback(room, event):
                assert room.room_id == ROOM
                await session.client.request_room_key(event)

            session.client.add_event_callback(callback, MegolmEvent)
            while batch := await session.next_batch():
                for record in batch.records:
                    if record.kind is RecordKind.TIMELINE:
                        assert "room_id" not in record.source
                        await session.dispatch(record)
                await session.ack(batch)
            assert len(sent) == 1
            request = sent[0]["messages"][USER]["*"]["body"]
            assert request["room_id"] == ROOM
            assert request["session_id"] == "missing-session"
            assert (
                session.client.outgoing_key_requests["missing-session"].room_id == ROOM
            )
        finally:
            await session.close()
            await session.client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("sliding", [False, True])
@pytest.mark.parametrize(
    "malformed",
    ["content-type", "missing-content", "missing-type", "non-object", "unhashable-id"],
)
async def test_malformed_invitation_is_retained_and_advances(
    tmp_path, sliding, malformed
):
    config = settings() if sliding else None
    session = open_session(tmp_path, config=config)
    event = {
        "type": "m.room.member",
        "sender": USER,
        "state_key": USER,
        "content": {"membership": "invite"},
    }
    if malformed == "content-type":
        event["content"] = "invalid-content"
    elif malformed == "missing-content":
        event.pop("content")
    elif malformed == "missing-type":
        event.pop("type")
    elif malformed == "non-object":
        event = 42
    else:
        event.update(event_id=[], content="invalid-content")
    root = (
        {
            "pos": "p1",
            "rooms": {ROOM: {"membership": "invite", "stripped_state": [event]}},
        }
        if sliding
        else {
            "next_batch": "s1",
            "rooms": {"invite": {ROOM: {"invite_state": {"events": [event]}}}},
        }
    )
    body = json.dumps(root).encode()
    try:
        await session._accept_response(body)
        assert not session.poisoned
    finally:
        await session.close()
    reopened = open_session(tmp_path, config=config)
    try:
        assert reopened.cursor == ("p1" if sliding else "s1")
        assert ROOM in reopened.client.invited_rooms
        records = []
        while batch := await reopened.next_batch():
            records.extend(batch.records)
            await reopened.ack(batch)
        expected = {} if malformed == "non-object" else event
        assert any(record.source == expected for record in records)
        assert not reopened.poisoned
    finally:
        await reopened.close()
