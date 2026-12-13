"""The durable adapter owns transactions, not application callbacks."""

import asyncio
import json
import sqlite3
import threading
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
from nio.rooms import MatrixRoom

from .store_test import fail_commit, held_commit, publish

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
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_commit_submission_failure_discards_mutated_client(
    tmp_path, monkeypatch, asynchronous
):
    session = open_session(tmp_path)
    store = session._store
    submit = store._writer.submit
    error = RuntimeError("cannot start writer for commit")

    def fail_submit(conn, sql, settle=None):
        if sql == "COMMIT":
            assert conn.in_transaction
            raise error
        return submit(conn, sql, settle)

    def mutate():
        session.client.rooms[ROOM] = MatrixRoom(ROOM, USER, encrypted=True)
        store.save_room_metadata(ROOM, "{}")
        store.set_cursor("uncommitted")

    try:
        monkeypatch.setattr(store._writer, "submit", fail_submit)
        with pytest.raises(RuntimeError) as failure:
            if asynchronous:
                async with store.async_transaction(on_body_error=session._poison):
                    mutate()
            else:
                with store.transaction(on_body_error=session._poison):
                    mutate()
        assert failure.value is error
        assert session.poisoned and session.client.disposed
        assert not store.database.in_transaction()
        assert store.database.is_closed() and store._lease.fd < 0
    finally:
        await session.close()
    reopened = open_session(tmp_path)
    try:
        assert reopened.cursor is None
        assert not reopened.client.rooms
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_poison_does_not_flush_deferred_ack_after_body_failure(
    tmp_path, monkeypatch
):
    session = open_session(tmp_path)
    store = session._store
    batch = await publish(store)
    await session.ack(batch)
    assert store._deferred_ack == batch.sequence
    error = ValueError("body failed")
    try:
        commits = fail_commit(
            monkeypatch, store, sqlite3.OperationalError("disk I/O error")
        )
        with pytest.raises(ValueError) as failure:
            async with store.async_transaction(on_body_error=session._poison):
                store.set_cursor("uncommitted")
                raise error
        assert failure.value is error
        assert not commits
        assert session.poisoned and session.client.disposed
        assert store.database.is_closed() and store._lease.fd < 0
    finally:
        await session.close()
    reopened = open_session(tmp_path)
    try:
        assert reopened.cursor is None
        assert await reopened.next_batch() == batch
    finally:
        await reopened.close()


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


@pytest.mark.asyncio
async def test_transient_callbacks_follow_the_sync_of_their_capture(tmp_path):
    nio_client = client()
    seen = []
    nio_client.add_presence_callback(
        lambda event: seen.append(session._store._committing),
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
        assert seen == [None]
    finally:
        await session.close()
        await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("failed", [False, True])
async def test_work_is_reported_only_after_its_commit(tmp_path, monkeypatch, failed):
    nio_client = client()
    session = open_session(tmp_path, nio_client)
    error = sqlite3.OperationalError("lost write") if failed else None
    started, release, _ = held_commit(monkeypatch, session._store, error)
    try:
        writing = asyncio.create_task(publish(session._store))
        waiting = asyncio.create_task(session.wait_for_work())
        assert await asyncio.to_thread(started.wait, 5)
        await asyncio.sleep(0)
        # The loop is responsive but cannot deliver the speculative batch.
        assert session._store.has_batches() and not waiting.done()
        release.set()
        if failed:
            for task in (writing, waiting):
                with pytest.raises(sqlite3.OperationalError, match="lost write"):
                    await task
            assert session.poisoned and nio_client.disposed
            with pytest.raises(LocalProtocolError):
                await session.wait_for_work()
        else:
            await writing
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
async def test_external_close_drains_run_without_waiting_for_wrapper_cleanup(tmp_path):
    session = open_session(tmp_path)
    await publish(session._store)
    cleanup = None

    async def run_and_close():
        nonlocal cleanup
        try:
            await session.run()
        finally:
            cleanup = asyncio.gather(session.close(), session.client.close())
            # A second cancellation can unwind the wrapper if close deadlocks.
            await asyncio.shield(cleanup)

    runner = asyncio.create_task(run_and_close())
    await asyncio.sleep(0)
    closing = asyncio.create_task(session.close())
    try:
        done, _ = await asyncio.wait((closing,), timeout=2)
        assert done, "close waited for its own completion through wrapper cleanup"
        await closing
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(runner, 5)
        assert session.closed and session.client.disposed
        assert session._store._lease.fd < 0
        await open_session(tmp_path).close()
    finally:
        if not closing.done():
            runner.cancel()
        await asyncio.gather(runner, closing, return_exceptions=True)
        if cleanup is not None:
            await cleanup
        await session.close()


async def _assert_foreign_close_rejected(close):
    attempt = asyncio.create_task(close())
    # Close drains through cancellation, so bound the wait without cancelling it.
    # The owning Runner exits first so a timed-out attempt can then unwind.
    done, _ = await asyncio.wait((attempt,), timeout=0.2)
    assert done, "close hung on a foreign event loop"
    with pytest.raises(RuntimeError, match="another event loop"):
        attempt.result()


def test_foreign_loop_close_leaves_paused_runner_active(tmp_path):
    session = open_session(tmp_path)
    store = session._store
    with store.transaction():
        store.publish(())  # Keep run() waiting for an ack, not polling the server.

    async def start_run():
        running = asyncio.create_task(session.run())
        await asyncio.sleep(0)
        return running

    try:
        with asyncio.Runner() as foreign, asyncio.Runner() as owning:
            running = owning.run(start_run())
            assert session._running is running
            foreign.run(_assert_foreign_close_rejected(session.close))
            assert not session.closing and not session.client.disposed
            assert not running.done() and not running.cancelling()
            owning.run(session.close())
        assert running.cancelled() and session.closed and session.client.disposed
        assert store.database.is_closed() and store._lease.fd < 0
    finally:
        asyncio.run(session.close())


@pytest.mark.parametrize("owner", ["store", "session"])
def test_foreign_loop_close_preserves_in_flight_close(tmp_path, owner):
    session = open_session(tmp_path)
    store = session._store
    target, close = (
        (store, store.aclose) if owner == "store" else (session, session.close)
    )

    async def start_close():
        caller = asyncio.create_task(close())
        await asyncio.sleep(0)
        return caller

    async def finish_close():
        await caller

    try:
        with asyncio.Runner() as foreign, asyncio.Runner() as owning:
            caller = owning.run(start_close())
            task = target._close_task
            assert task is not None and not task.done()
            foreign.run(_assert_foreign_close_rejected(close))
            assert target._close_task is task and not task.done()
            owning.run(finish_close())
        assert target._close_task is None
        assert store.database.is_closed() and store._lease.fd < 0
        if owner == "session":
            assert session.closed and session.client.disposed
    finally:
        asyncio.run(session.close())


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_first_close", [False, True])
async def test_close_reports_a_failed_commit_after_all_waiters_cancel(
    tmp_path, monkeypatch, fail_first_close
):
    class FailFirstClose(sqlite3.Connection):
        def close(self):
            nonlocal fail_first_close
            if fail_first_close:
                fail_first_close = False
                raise sqlite3.OperationalError("native close failed")
            super().close()

    connect = sqlite3.connect
    with monkeypatch.context() as patch:
        patch.setattr(
            sqlite3,
            "connect",
            lambda *a, **kw: connect(*a, **kw, factory=FailFirstClose),
        )
        session = open_session(tmp_path)
    error = sqlite3.OperationalError("lost write")
    started, release, _ = held_commit(monkeypatch, session._store, error)
    waiting = [
        asyncio.create_task(publish(session._store)),
        asyncio.create_task(session.wait_for_work()),
    ]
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
        with pytest.raises(sqlite3.OperationalError) as exc:
            await session.close()
        assert exc.value is error
        assert session.closed and session.poisoned and session.client.disposed
        assert session._store._lease.fd < 0
        assert await session.close() is None
    finally:
        await session.close()


@pytest.mark.parametrize("owner", ["store", "session"])
@pytest.mark.parametrize("cancel_caller", [False, True], ids=["loop", "caller"])
def test_cancelled_close_drains_before_loop_shutdown(
    tmp_path, monkeypatch, owner, cancel_caller
):
    session = open_session(tmp_path)
    store = session._store
    worker = store._writer._thread
    started, release, _ = held_commit(monkeypatch, store)

    async def shutdown():
        asyncio.create_task(publish(store))
        assert await asyncio.to_thread(started.wait, 5)
        close = store.aclose if owner == "store" else session.close
        closing = asyncio.create_task(close())
        await asyncio.sleep(0)
        loop = asyncio.get_running_loop()
        loop.call_later(0.02, release.set)
        if cancel_caller:
            closing.cancel()
            loop.call_soon(closing.cancel)
            with pytest.raises(asyncio.CancelledError):
                await closing
        # Otherwise asyncio.run() cancels both the caller and teardown tasks.

    try:
        asyncio.run(shutdown())
    finally:
        release.set()
    assert store._lease.fd < 0 and not worker.is_alive()
    if owner == "session":
        assert session.closed and session.client.disposed
    asyncio.run(session.close())
    reopened = open_session(tmp_path)
    asyncio.run(reopened.close())


@pytest.mark.parametrize("worker", ["checkpointer", "writer"])
def test_loop_shutdown_waits_for_worker_and_releases_lease(
    tmp_path, monkeypatch, worker
):
    session = open_session(tmp_path)
    store = session._store
    owner, method = (
        (store._checkpointer, "close")
        if worker == "checkpointer"
        else (store._writer, "stop")
    )
    stop = getattr(owner, method)
    stopping, release = threading.Event(), threading.Event()

    def held_stop():
        stopping.set()
        assert release.wait(5), "test did not release teardown"
        stop()

    monkeypatch.setattr(owner, method, held_stop)

    async def shutdown():
        asyncio.create_task(session.close())
        assert await asyncio.to_thread(stopping.wait, 5)
        assert store._lease.fd >= 0
        asyncio.get_running_loop().call_later(0.02, release.set)

    try:
        asyncio.run(shutdown())
    finally:
        release.set()
    assert session.closed and store.database.is_closed() and store._lease.fd < 0
    asyncio.run(open_session(tmp_path).close())


@pytest.mark.asyncio
@pytest.mark.parametrize("retry_sync", [False, True])
async def test_incomplete_teardown_can_be_retried(tmp_path, monkeypatch, retry_sync):
    session = open_session(tmp_path)
    store = session._store

    async def interrupted():
        raise asyncio.CancelledError

    with monkeypatch.context() as patch:
        patch.setattr(store, "_aclose", interrupted)
        with pytest.raises(asyncio.CancelledError):
            await session.close()
    assert not session.closed and store._lease.fd >= 0
    if retry_sync:
        store.close()
    await session.close()
    assert session.closed and store._lease.fd < 0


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
async def test_client_ended_during_the_commit_fails_without_attribute_error(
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
    started, release, _ = held_commit(monkeypatch, session._store)
    ending, torn_down = None, asyncio.Event()
    try:
        writing = asyncio.create_task(publish(session._store))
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
            # The closing session waits for the same commit, behind the call.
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
        await writing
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
async def test_room_send_chooses_plaintext_only_after_the_commit(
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
    started, release, _ = held_commit(monkeypatch, session._store)
    try:
        # As after a capture, whose commit the runner waits for.
        writing = asyncio.create_task(publish(session._store))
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
        await writing
        monkeypatch.undo()
        await session.close()
        await nio_client.close()
