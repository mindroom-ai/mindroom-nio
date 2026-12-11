"""The durable adapter owns transactions, not application callbacks."""

import asyncio
import errno
import json
import os
import shutil
import sqlite3
import threading
from contextlib import closing
from types import SimpleNamespace
from uuid import UUID

import pytest
from aiohttp import ClientSession
from peewee import OperationalError

from nio import (
    AsyncClient,
    AsyncClientConfig,
    Event,
    PresenceEvent,
    RoomMessageText,
    TimelineEventProvenance,
)
from nio.durable import DurableSyncConfig, open_durable_sync
from nio.durable.codec import restore_event
from nio.durable.model import RecordKind, SyncRecord
from nio.exceptions import LocalProtocolError

from .store_test import commit_unsynced, held_fsync

USER = "@alice:example.org"
ROOM = "!room:example.org"
CONSUMER = UUID("87a00a8b-3c97-4a11-8d90-35e7c6978a37")


def client():
    result = AsyncClient(
        "https://example.org",
        USER,
        "ALICE",
        store_path=None,
        config=AsyncClientConfig(),
    )
    result.restore_login(USER, "ALICE", "test-token")
    return result


def response(*, token="s1", messages=1):
    return json.dumps(
        {
            "next_batch": token,
            "rooms": {
                "join": {
                    ROOM: {
                        "state": {
                            "events": [
                                {
                                    "type": "m.room.member",
                                    "state_key": USER,
                                    "sender": USER,
                                    "event_id": "$join",
                                    "origin_server_ts": 1,
                                    "content": {
                                        "membership": "join",
                                        "displayname": "Alice",
                                    },
                                }
                            ]
                        },
                        "timeline": {
                            "events": [
                                {
                                    "type": "m.room.message",
                                    "sender": USER,
                                    "event_id": f"$message-{index}",
                                    "origin_server_ts": 2 + index,
                                    "content": {
                                        "msgtype": "m.text",
                                        "body": f"hello {index}",
                                    },
                                }
                                for index in range(messages)
                            ]
                        },
                    }
                }
            },
        }
    ).encode()


def open_session(path, nio_client=None, config=None):
    return open_durable_sync(
        nio_client or client(), consumer_id=CONSUMER, store_path=path, config=config
    )


def capture_unprepared(session, body, *, full_state=False):
    """Commit input without preparing it, as earlier releases could leave it."""
    with session._store.transaction():
        session._store.capture(body)
        session._store.save_continuation(
            {
                "full_state": full_state,
                "newly_joined_room": None,
                "transport": "classic",
            }
        )


@pytest.mark.asyncio
async def test_prepare_commits_replayable_messages_without_callbacks(tmp_path):
    nio_client = client()
    callbacks = []
    nio_client.add_event_callback(
        lambda room, event: callbacks.append(event), RoomMessageText
    )
    session = open_session(tmp_path, nio_client)
    try:
        await session._accept_response(response(messages=3))
        assert callbacks == []
        batches = []
        while batch := await session.next_batch():
            batches.append(batch)
            await session.ack(batch)
        records = [
            record
            for batch in batches
            for record in batch.records
            if record.kind is RecordKind.TIMELINE
        ]
        assert [restore_event(record).body for record in records] == [
            "hello 0",
            "hello 1",
            "hello 2",
        ]
        assert nio_client.rooms[ROOM].users[USER].display_name == "Alice"
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_membership_batches_count_queued_bytes_once(tmp_path, monkeypatch):
    body = json.loads(response())
    state = body["rooms"]["join"][ROOM]["state"]["events"]
    state.extend(
        dict(
            state[0],
            state_key=f"@member-{index}:example.org",
            event_id=f"$join-{index}",
        )
        for index in range(64)
    )
    session = open_session(tmp_path)
    execute_sql = session._store.database.execute_sql
    aggregate_queries = 0

    def counted_execute(sql, *args, **kwargs):
        nonlocal aggregate_queries
        if "SUM(" in sql:
            aggregate_queries += 1
        return execute_sql(sql, *args, **kwargs)

    monkeypatch.setattr(session._store.database, "execute_sql", counted_execute)
    try:
        await session._accept_response(json.dumps(body).encode())
        assert aggregate_queries == 1
        identifiers = []
        while batch := await session.next_batch():
            identifiers.extend(record.source["event_id"] for record in batch.records)
            await session.ack(batch)
        assert identifiers == [
            "$join",
            *(f"$join-{index}" for index in range(64)),
            "$message-0",
        ]
        assert len(session.client.rooms[ROOM].users) == 65
    finally:
        await session.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "limits",
    [{"max_batch_records": 2}, {"max_batch_bytes": 1200}],
    ids=["record-splits", "byte-splits"],
)
async def test_recursive_publication_checks_cumulative_pending_bytes(tmp_path, limits):
    body = json.loads(response(messages=4))
    events = body["rooms"]["join"][ROOM]["timeline"]["events"]
    for event in events:
        event["content"]["body"] = "a" * 600
    records = tuple(SyncRecord(RecordKind.TIMELINE, ROOM, event) for event in events)
    session = open_session(
        tmp_path, config=DurableSyncConfig(max_pending_bytes=2500, **limits)
    )
    try:
        with (
            pytest.raises(LocalProtocolError, match="pending bound"),
            session._store.transaction(),
        ):
            session._publish_records(records)
        assert await session.next_batch() is None
        assert session._store.pending_bytes == 0
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_captured_input_is_prepared_after_restart(tmp_path):
    session = open_session(tmp_path)
    capture_unprepared(session, response())
    await session.close()
    reopened = open_session(tmp_path)
    try:
        await reopened._prepare_pending()
        events = []
        while batch := await reopened.next_batch():
            events.extend(
                restore_event(record)
                for record in batch.records
                if record.kind is RecordKind.TIMELINE
            )
            await reopened.ack(batch)
        assert [event.body for event in events] == ["hello 0"]
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_committed_output_and_room_state_reopen_without_processing_again(
    tmp_path, monkeypatch
):
    session = open_session(tmp_path)
    await session._accept_response(response())
    first = await session.next_batch()
    await session.close()
    nio_client = client()

    def must_not_process(*args, **kwargs):
        raise AssertionError("committed output was processed twice")

    monkeypatch.setattr(nio_client, "_iter_sync", must_not_process)
    reopened = open_session(tmp_path, nio_client)
    try:
        assert await reopened.next_batch() == first
        assert nio_client.rooms[ROOM].users[USER].display_name == "Alice"
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_preparation_failure_discards_mutated_client_and_keeps_cursor(
    tmp_path, monkeypatch
):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    original = nio_client._iter_sync

    def fail_after_mutation(*args, **kwargs):
        for item in original(*args, **kwargs):
            if item.route == "event":
                raise RuntimeError("interrupted projection")
            yield item

    monkeypatch.setattr(nio_client, "_iter_sync", fail_after_mutation)
    with pytest.raises(RuntimeError, match="interrupted projection"):
        await session._accept_response(response())
    with pytest.raises(LocalProtocolError):
        await session.next_batch()
    reopened = open_session(tmp_path)
    try:
        assert reopened.client.rooms == {}
        assert reopened._store.input is None
        assert reopened.cursor is None
        # The server repeats a response whose cursor was never committed.
        await reopened._accept_response(response())
        assert reopened.client.rooms[ROOM].users[USER].display_name == "Alice"
    finally:
        await reopened.close()
        await session.close()


@pytest.mark.asyncio
async def test_batch_count_bound_preserves_all_messages(tmp_path):
    session = open_session(tmp_path, config=DurableSyncConfig(max_batch_records=2))
    try:
        await session._accept_response(response(messages=7))
        identifiers = []
        while batch := await session.next_batch():
            assert len(batch.records) <= 2
            identifiers.extend(
                record.source["event_id"]
                for record in batch.records
                if record.kind is RecordKind.TIMELINE
            )
            await session.ack(batch)
        assert identifiers == [f"$message-{index}" for index in range(7)]
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_ordinary_sync_cannot_mutate_an_attached_durable_client(tmp_path):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    try:
        with pytest.raises(LocalProtocolError, match="durable"):
            await nio_client.sync()
        assert session._store.cursor is None
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_batch_byte_bound_splits_without_dropping_messages(tmp_path):
    body = json.loads(response(messages=4))
    for event in body["rooms"]["join"][ROOM]["timeline"]["events"]:
        event["content"]["body"] = "a" * 600
    session = open_session(tmp_path, config=DurableSyncConfig(max_batch_bytes=1200))
    try:
        await session._accept_response(json.dumps(body).encode())
        sizes = session._store.database.execute_sql(
            "SELECT length(CAST(records AS BLOB)) FROM NioDurableBatch"
        ).fetchall()
        assert all(size <= 1200 for (size,) in sizes)
        identifiers = []
        while batch := await session.next_batch():
            identifiers.extend(
                record.source["event_id"]
                for record in batch.records
                if record.kind is RecordKind.TIMELINE
            )
            await session.ack(batch)
        assert identifiers == ["$message-0", "$message-1", "$message-2", "$message-3"]
    finally:
        await session.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("config", "bound"),
    [
        (DurableSyncConfig(max_batch_bytes=100), "batch bound"),
        (DurableSyncConfig(max_pending_bytes=100), "pending bound"),
        (
            DurableSyncConfig(max_batch_records=1, max_pending_bytes=700),
            "pending bound",
        ),
    ],
)
async def test_prepared_capacity_failure_keeps_cursor_and_poisons_client(
    tmp_path, config, bound
):
    session = open_session(tmp_path, config=config)
    with pytest.raises(LocalProtocolError, match=bound):
        await session._accept_response(response())
    with pytest.raises(LocalProtocolError):
        await session.next_batch()
    reopened = open_session(tmp_path)
    try:
        assert reopened._store.input is None
        assert reopened._store.next_batch() is None
        assert reopened._store.cursor is None
    finally:
        await reopened.close()
        await session.close()


@pytest.mark.asyncio
async def test_invited_room_member_projection_survives_restart(tmp_path):
    session = open_session(tmp_path)
    body = {
        "next_batch": "invited",
        "rooms": {
            "invite": {
                ROOM: {
                    "invite_state": {
                        "events": [
                            {
                                "type": "m.room.member",
                                "sender": "@bob:example.org",
                                "state_key": USER,
                                "content": {
                                    "membership": "invite",
                                    "displayname": "Invited Alice",
                                },
                            }
                        ]
                    },
                }
            }
        },
    }
    await session._accept_response(json.dumps(body).encode())
    assert (
        session.client.invited_rooms[ROOM].users[USER].display_name == "Invited Alice"
    )
    await session.close()
    reopened = open_session(tmp_path)
    try:
        assert (
            reopened.client.invited_rooms[ROOM].users[USER].display_name
            == "Invited Alice"
        )
    finally:
        await reopened.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("failed", [False, True])
async def test_started_ordinary_sync_rejects_durable_attachment(
    tmp_path, monkeypatch, failed
):
    nio_client = client()
    started, finish = asyncio.Event(), asyncio.Event()

    async def send(*args, **kwargs):
        started.set()
        await finish.wait()
        raise RuntimeError("ordinary request failed")

    monkeypatch.setattr(nio_client, "_send", send)
    pending = asyncio.create_task(nio_client.sync())
    await started.wait()
    try:
        if failed:
            finish.set()
            with pytest.raises(RuntimeError, match="ordinary request failed"):
                await pending
        with pytest.raises(LocalProtocolError, match="fresh"):
            open_session(tmp_path, nio_client)
        assert not tuple(tmp_path.glob("*.db"))
    finally:
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)
        await nio_client.close()


def _encrypted_response(token):
    body = json.loads(response(token=token, messages=1))
    room = body["rooms"]["join"][ROOM]
    room["state"]["events"] = []
    room["timeline"]["events"].insert(
        0,
        {
            "type": "m.room.encrypted",
            "sender": "@mallory:example.org",
            "event_id": "$cipher",
            "origin_server_ts": 5,
            "content": {
                "algorithm": "m.megolm.v1.aes-sha2",
                "sender_key": "mallory-key",
                "ciphertext": "AgAAAA",
                "session_id": "session",
                "device_id": "MALLORY",
            },
        },
    )
    return json.dumps(body).encode()


async def _drain(session):
    records = []
    while batch := await session.next_batch():
        records.extend(batch.records)
        await session.ack(batch)
    return records


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "plaintext",
    [
        {
            "type": "m.room.message",
            "content": {"msgtype": "m.text", "body": "hi"},
            "unsigned": 5,
        },
        {
            "type": "m.room.member",
            "state_key": USER,
            "content": {"membership": "join"},
            "unsigned": {"prev_content": 5},
        },
        {
            "type": "m.room.message",
            "event_id": "$forged",
            "sender": "@forged:example.org",
            "origin_server_ts": "1",
        },
        {"content": {"msgtype": "m.text", "body": "hi"}},
        5,
    ],
    ids=["unsigned", "prev-content", "plaintext-timestamp", "no-type", "not-an-object"],
)
async def test_malformed_megolm_plaintext_never_stops_durable_sync(tmp_path, plaintext):
    """Any room member chooses the Megolm plaintext, so it must settle, not raise."""
    session = open_session(tmp_path)
    olm = session.client.olm
    try:
        await session._accept_response(response(messages=0))
        await _drain(session)
        with session._store.transaction():
            session._store.finish_input()
        olm.create_outbound_group_session(ROOM)
        group = olm.outbound_group_sessions[ROOM]
        body = json.loads(_encrypted_response("s2"))
        cipher = body["rooms"]["join"][ROOM]["timeline"]["events"][0]
        cipher["content"].update(
            sender_key=olm.account.identity_keys["curve25519"],
            session_id=group.id,
            ciphertext=group._session.encrypt(
                json.dumps(plaintext).encode()
            ).to_base64(),
        )

        await session._accept_response(json.dumps(body).encode())
        records = await _drain(session)

        restored = [
            restore_event(record)
            for record in records
            if record.kind is RecordKind.TIMELINE
        ]
        assert len(restored) == 2
        assert restored[1].body == "hello 0"
    finally:
        await session.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "plaintext",
    [
        {"state_key": USER, "content": {"membership": "leave"}},
        {"state_key": "@bob:example.org", "content": {"membership": 5}},
    ],
    ids=["own-leave", "malformed-state"],
)
async def test_decrypted_state_never_changes_durable_membership(tmp_path, plaintext):
    """Matrix never encrypts state, so state-shaped Megolm plaintext is just a message."""
    session = open_session(tmp_path)
    client = session.client
    try:
        await session._accept_response(response(messages=0))
        await _drain(session)
        with session._store.transaction():
            session._store.finish_input()
        source = {
            "type": "m.room.member",
            "event_id": "$cipher",
            "sender": "@mallory:example.org",
            "origin_server_ts": 5,
            **plaintext,
        }
        forged = Event.parse_event(source)
        forged.decrypted = isinstance(forged, Event)
        client._decrypt_timeline_event = lambda event, _room_id: (
            forged if event.event_id == "$cipher" else None
        )

        await session._accept_response(_encrypted_response("s2"))
        records = await _drain(session)

        assert ROOM in client.rooms
        assert not [record.membership for record in records if record.membership]
        assert not [
            record
            for record in records
            if record.kind is RecordKind.TIMELINE
            and record.provenance is TimelineEventProvenance.HISTORY
        ]
    finally:
        await session.close()


def durable(session):
    return session._store._wal.synced == session._store._wal.commits


@pytest.mark.asyncio
async def test_answers_from_durable_state_wait_for_the_wal_fsync(tmp_path):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    try:
        await session._accept_response(response())
        answers = {
            "next_batch": session.next_batch,
            "dispatch": lambda: session.dispatch(SyncRecord(RecordKind.LOSS, ROOM, {})),
            "room_ready": lambda: session.wait_for_room_ready(ROOM),
            "membership": lambda: session.change_membership(
                operation_id=UUID(int=1),
                room_id=ROOM,
                previous_membership="leave",
                previous_epoch=0,
                current_membership="join",
            ),
            "export_keys": lambda: nio_client.export_keys(
                str(tmp_path / "keys.txt"), "passphrase", count=1
            ),
        }
        for name, answer in answers.items():
            commit_unsynced(session._store)
            await answer()
            assert durable(session), name
    finally:
        await session.close()
        await nio_client.close()


@pytest.mark.asyncio
async def test_transient_callbacks_follow_the_sync_of_their_capture(tmp_path):
    nio_client = client()
    seen = []
    nio_client.add_presence_callback(
        lambda event: seen.append((session._store._wal.commits, durable(session))),
        PresenceEvent,
    )
    session = open_session(tmp_path, nio_client)
    try:
        body = json.loads(response())
        body["presence"] = {
            "events": [
                {
                    "type": "m.presence",
                    "sender": USER,
                    "content": {"presence": "online"},
                }
            ]
        }
        await session._accept_response(json.dumps(body).encode())
        # Capture left its fsync to make_durable(), which ran first.
        assert seen == [(1, True)]
    finally:
        await session.close()
        await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("failed", [False, True])
async def test_work_is_reported_only_after_its_wal_fsync(tmp_path, monkeypatch, failed):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    error = OSError(errno.EIO, "lost write") if failed else None
    started, release, _ = held_fsync(monkeypatch, error)
    try:
        commit_unsynced(session._store)
        waiting = asyncio.create_task(session.wait_for_work())
        assert await asyncio.to_thread(started.wait, 5)
        await asyncio.sleep(0.01)
        # The batch is committed, but a power loss could still take it back.
        assert session._store.has_batches() and not waiting.done()
        release.set()
        if failed:
            with pytest.raises(OSError, match="lost write"):
                await waiting
            assert session.poisoned and nio_client.disposed
            with pytest.raises(LocalProtocolError):
                await session.wait_for_work()
        else:
            await waiting
            assert await session.next_batch() is not None
    finally:
        release.set()
        monkeypatch.undo()
        assert await session.close() is None  # A waiter already saw any failure.
        await nio_client.close()


@pytest.mark.asyncio
async def test_close_refuses_an_open_transaction_without_stopping_the_session(tmp_path):
    session = open_session(tmp_path)
    store = session._store
    # Give the runner a batch to wait on so it does not poll the server.
    with store.transaction():
        store.publish(())
    runner = asyncio.create_task(session.run())
    try:
        await asyncio.sleep(0)
        assert session._running is runner
        with store.database.atomic():
            with pytest.raises(OperationalError, match="transaction is open"):
                await session.close()
            assert session.closing is False and session.closed is False
            assert not session.client.disposed
            assert session._running is runner and not runner.cancelling()
            assert not store.database.is_closed() and store._lease.fd >= 0

        await session.close()
        assert session.closed and session.client.disposed and runner.cancelled()
        assert store.database.is_closed() and store._lease.fd < 0
        await open_session(tmp_path).close()
    finally:
        await session.close()
        store.close()


@pytest.mark.asyncio
async def test_close_reports_a_failed_wal_fsync_after_all_waiters_cancel(
    tmp_path, monkeypatch
):
    session = open_session(tmp_path)
    commit_unsynced(session._store)
    error = OSError(errno.EIO, "lost write")
    started, release, _ = held_fsync(monkeypatch, error)
    waiting = [asyncio.create_task(session.wait_for_work()) for _ in range(2)]
    try:
        try:
            assert await asyncio.to_thread(started.wait, 5)
            for task in waiting:
                task.cancel()
            for task in waiting:
                with pytest.raises(asyncio.CancelledError):
                    await task
        finally:
            release.set()
        async with asyncio.timeout(5):
            while not session.poisoned:
                await asyncio.sleep(0.001)
        assert not session.closed
        with pytest.raises(OSError) as exc:
            await session.close()
        assert exc.value is error
        assert session.closed and session.poisoned and session.client.disposed
        assert session._store._lease.fd < 0
        assert await session.close() is None
    finally:
        await session.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("call", "end", "raises"),
    [
        ("send", "close", True),
        ("send", "closing", True),
        ("send", "session", True),
        ("room_send", "close", True),
        ("room_send", "closing", True),
        ("export_keys", "close", False),
        ("export_keys", "dispose", True),
        ("export_keys", "session", True),
    ],
)
async def test_client_ended_during_the_wal_fsync_fails_without_attribute_error(
    tmp_path, monkeypatch, call, end, raises
):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    # A room that room_send() may send plaintext to.
    await session._accept_response(response())
    attempts = []

    async def request(self, method, url, **kwargs):
        attempts.append(url)
        raise Offline

    monkeypatch.setattr(ClientSession, "request", request)
    started, release, _ = held_fsync(monkeypatch)
    ending, torn_down = None, asyncio.Event()
    try:
        commit_unsynced(session._store)
        keys = tmp_path / "keys.txt"
        calls = {
            "send": lambda: nio_client.send("GET", "/_matrix/client/versions"),
            "room_send": lambda: nio_client.room_send(
                ROOM, "m.room.message", {"body": "hello"}
            ),
            "export_keys": lambda: nio_client.export_keys(str(keys), "pass", count=1),
        }
        waiting = asyncio.create_task(calls[call]())
        assert await asyncio.to_thread(started.wait, 5)
        if end == "close":
            await nio_client.close()
        elif end == "closing":
            # aiohttp closes the session before it has torn down the connector.
            connector = nio_client.client_session.connector
            closed, close = asyncio.Event(), connector.close

            async def held_close():
                await close()
                closed.set()
                await torn_down.wait()

            monkeypatch.setattr(connector, "close", held_close)
            ending = asyncio.create_task(nio_client.close())
            await closed.wait()
            assert nio_client.client_session.closed
        elif end == "session":
            # The closing session waits for the same fsync, behind the call.
            ending = asyncio.create_task(session.close())
            await asyncio.sleep(0)
            assert session.closing and not session.closed
        else:
            nio_client._dispose()
        release.set()
        if raises:
            with pytest.raises(LocalProtocolError):
                await waiting
        else:
            # Exporting keys needs no HTTP session.
            await waiting
        # No request reopened the HTTP session behind close().
        assert keys.exists() is not raises and not attempts
    finally:
        release.set()
        torn_down.set()
        monkeypatch.undo()
        if ending is not None:
            await ending
        await session.close()
        await nio_client.close()


class Offline(Exception):
    """Ends a call at its first HTTP attempt."""


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [None, "encrypted", "loss"])
async def test_room_send_chooses_plaintext_only_after_the_wal_fsync(
    tmp_path, monkeypatch, change
):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    await session._accept_response(response())
    room = nio_client.rooms[ROOM]
    assert session._room_ready(ROOM) and not room.encrypted
    attempts = []

    async def request(method, url, **kwargs):
        attempts.append(url)
        raise Offline

    async def close():
        pass

    nio_client.client_session = SimpleNamespace(
        closed=False, request=request, close=close
    )
    started, release, _ = held_fsync(monkeypatch)
    try:
        # As after a capture, whose fsync the runner waits for.
        commit_unsynced(session._store)
        sending = asyncio.create_task(
            nio_client.room_send(ROOM, "m.room.message", {"body": "secret"})
        )
        assert await asyncio.to_thread(started.wait, 5)
        # The runner then applies the response while the call still waits.
        if change == "encrypted":
            room.encrypted = True
        elif change == "loss":
            session._metadata[ROOM]["baseline"] = False
        release.set()
        with pytest.raises(LocalProtocolError if change == "loss" else Offline):
            await sending
        plaintext = [url for url in attempts if "/send/m.room.message/" in url]
        # Only the unchanged room gets plaintext, as its first request.
        assert plaintext == (attempts if change is None else [])
        assert len(attempts) == (change != "loss")
    finally:
        release.set()
        monkeypatch.undo()
        await session.close()
        await nio_client.close()


@pytest.mark.asyncio
async def test_cancelled_close_leaves_a_failed_wal_fsync_to_poison_the_session(
    tmp_path, monkeypatch
):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    commit_unsynced(session._store)
    started, release, _ = held_fsync(monkeypatch, OSError(errno.EIO, "lost write"))
    waiting = asyncio.create_task(session.wait_for_work())
    ending = asyncio.create_task(session.close())
    assert await asyncio.to_thread(started.wait, 5)
    # The cancelled close() joins the worker before the loop settles its fsync.
    ending.cancel()
    release.set()
    with pytest.raises(OSError, match="lost write"):
        await ending
    monkeypatch.undo()
    assert session.closed and nio_client.disposed and session._store._lease.fd < 0
    # The failure still reaches the other waiter and poisons the session.
    with pytest.raises(OSError, match="lost write"):
        await waiting
    assert session.poisoned
    await nio_client.close()


@pytest.mark.asyncio
async def test_closing_reports_a_wal_fsync_that_fails_as_the_runner_stops(
    tmp_path, monkeypatch
):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    polls = iter([response()])

    async def request(*args, **kwargs):
        return next(polls)

    session._transport.request = request
    started, release, _ = held_fsync(monkeypatch, OSError(errno.EIO, "lost write"))
    runner = asyncio.create_task(session.run())
    try:
        # The runner waits for the fsync of the response it captured.
        assert await asyncio.to_thread(started.wait, 5)
        ending = asyncio.create_task(session.close())
        release.set()
        # The fsync fails before the cancelled runner has stopped.
        session._store._wal._thread.join()
        with pytest.raises(OSError, match="lost write"):
            await ending
        assert session.closed and session.poisoned and nio_client.disposed
        assert runner.cancelled() and session._store._lease.fd < 0
    finally:
        release.set()
        monkeypatch.undo()
        await session.close()
        await nio_client.close()


@pytest.mark.asyncio
async def test_the_runner_raises_the_failed_fsync_of_an_inherited_wal(
    tmp_path, monkeypatch
):
    killed = open_session(tmp_path / "killed")
    # A killed process leaves its WAL behind, here with nothing to deliver.
    shutil.copytree(tmp_path / "killed", tmp_path / "store")
    await killed.close()
    nio_client = client()
    session = open_session(tmp_path / "store", nio_client)
    wal = session._store._wal
    assert (wal.synced, wal.commits) == (0, 1) and not session._store.has_batches()
    _, release, _ = held_fsync(monkeypatch, OSError(errno.EIO, "lost write"))
    release.set()
    try:
        # The runner waits for the fsync itself, before its first poll would.
        with pytest.raises(OSError, match="lost write"):
            await session.run()
        assert session.poisoned and nio_client.disposed
        assert nio_client.client_session is None
    finally:
        monkeypatch.undo()
        await session.close()
        await nio_client.close()


@pytest.mark.asyncio
async def test_closing_poisons_the_session_when_its_own_wal_fsync_fails(
    tmp_path, monkeypatch
):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    store = session._store
    commit_unsynced(store)

    async def cancelled():
        raise asyncio.CancelledError

    # As when close() is cancelled before an fsync worker ran: the store is
    # left to sync on the loop.
    monkeypatch.setattr(store, "make_durable", cancelled)
    on_loop = []

    def fail(fd):
        on_loop.append(threading.current_thread() is threading.main_thread())
        raise OSError(errno.EIO, "lost write")

    monkeypatch.setattr(os, "fsync", fail)
    with pytest.raises(OSError, match="lost write"):
        await session.close()
    monkeypatch.undo()
    assert on_loop and all(on_loop)
    assert session.closed and session.poisoned and nio_client.disposed
    assert store._closed and store.database.is_closed() and store._lease.fd < 0
    await nio_client.close()
    await open_session(tmp_path).close()


@pytest.mark.asyncio
async def test_closing_reports_a_failed_final_wal_fsync_after_releasing_everything(
    tmp_path, monkeypatch
):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    store = session._store
    with closing(sqlite3.connect(store.path)) as reader:
        commit_unsynced(store)
        # An open read transaction keeps SQLite's closing checkpoint from
        # syncing the WAL.
        reader.execute("BEGIN")
        reader.execute("SELECT COUNT(*) FROM NioDurableBatch").fetchone()
        on_loop = []

        def fail(fd):
            on_loop.append(threading.current_thread() is threading.main_thread())
            raise OSError(errno.EIO, "lost write")

        monkeypatch.setattr(os, "fsync", fail)
        with pytest.raises(OSError, match="lost write"):
            await session.close()
        monkeypatch.undo()
        # The fsync ran off the loop, and its failure left nothing held.
        assert on_loop and not any(on_loop)
        assert session.closed and session.poisoned and nio_client.disposed
        assert store._closed and store.database.is_closed() and store._lease.fd < 0
        await nio_client.close()
        await open_session(tmp_path).close()
