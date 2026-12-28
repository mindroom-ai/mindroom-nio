"""Crash boundaries and ownership of the compact durable store."""

import asyncio
import shutil
import sqlite3
import threading
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import peewee
import pytest
from helpers import symlink_or_skip
from vodozemac import LibolmPickleException

from nio.crypto import DeviceStore, OlmAccount, OlmDevice, TrustState
from nio.durable import store as durable_store
from nio.durable._wal import _SqliteWriter, _WriteJob
from nio.durable.model import RecordKind, SyncRecord
from nio.durable.store import DurableStore, _Database
from nio.exceptions import LocalProtocolError
from nio.store import DefaultStore, SqliteStore

USER = "@alice:example.org"
DEVICE = "ALICE"
CONSUMER = UUID("4f840c4b-c85c-4fb1-b153-0dcefe4361eb")


def open_store(path, **kwargs):
    return DurableStore(
        path,
        user_id=USER,
        device_id=DEVICE,
        consumer_id=kwargs.pop("consumer_id", CONSUMER),
        **kwargs,
    )


def message(event_id="$one"):
    return SyncRecord(
        RecordKind.TIMELINE,
        "!room:example.org",
        {"event_id": event_id, "type": "m.room.message", "content": {"body": "hello"}},
    )


def test_retained_input_and_batch_survive_reopen_without_delivery_writes(tmp_path):
    store = open_store(tmp_path)
    stream_id = store.stream_id
    with store.transaction():
        store.capture(b'{"next_batch":"s1"}')
        batch = store.publish((message(),), completes_sync=True)
        store.set_cursor("s1")
    store.close()

    reopened = open_store(tmp_path)
    try:
        assert reopened.stream_id == stream_id
        assert reopened.cursor == "s1"
        assert reopened.input == (b'{"next_batch":"s1"}', {})
        connection = reopened.database.connection()
        changes = connection.total_changes
        assert reopened.next_batch() == batch
        assert reopened.next_batch() == batch
        assert connection.total_changes == changes
        assert batch.sequence == 1
        assert batch.records[0].source["event_id"] == "$one"
        assert batch.completes_sync
    finally:
        reopened.close()


def test_crypto_and_output_rollback_together(tmp_path):
    store = open_store(tmp_path)
    account = OlmAccount()
    with store.transaction():
        store.matrix.save_account(account)
    identity = account.identity_keys
    with pytest.raises(RuntimeError, match="transaction interrupted"):
        with store.transaction():
            store.matrix.save_account(OlmAccount())
            store.publish((message(),))
            store.set_cursor("lost")
            raise RuntimeError("transaction interrupted")
    store.close()

    reopened = open_store(tmp_path)
    try:
        assert reopened.matrix.load_account().identity_keys == identity
        assert reopened.next_batch() is None
        assert reopened.cursor is None
    finally:
        reopened.close()


def test_update_without_local_intent_does_not_cache_one(tmp_path):
    with closing(open_store(tmp_path)) as store:
        with store.transaction():
            store.save_local_intent({"room_id": "!room:example.org"})
            assert store.read_local_intent() is None
        assert store.read_local_intent() is None


def test_ack_is_ordered_and_idempotent(tmp_path):
    store = open_store(tmp_path)
    try:
        with store.transaction():
            first = store.publish((message(),))
            second = store.publish((message("$two"),))
        with pytest.raises(LocalProtocolError, match="oldest"):
            store.ack(second)
        assert store.next_batch() == first
        store.ack(first)
        store.ack(first)
        assert store.next_batch() == second
        store.ack(second)
        assert store.next_batch() is None
    finally:
        store.close()


@pytest.mark.parametrize("sqlite_version", [(3, 42, 0), (3, 43, 0)])
def test_pending_bytes_counts_utf8_not_characters(
    tmp_path, monkeypatch, sqlite_version
):
    store = open_store(tmp_path)
    try:
        if store.database.server_version < (3, 43, 0) and sqlite_version >= (3, 43, 0):
            pytest.skip("SQLite lacks octet_length")
        monkeypatch.setattr(store.database, "server_version", sqlite_version)
        assert store.pending_bytes == 0
        with store.transaction():
            # Nine Unicode characters occupy thirteen UTF-8 bytes.
            store.database.execute_sql(
                "INSERT INTO NioDurableBatch(records,completes_sync) VALUES(?,0)",
                ('["é","😀"]',),
            )
            store.publish((), completes_sync=True)
            assert store.pending_bytes == 15
    finally:
        store.close()


def test_pending_bytes_tracks_rollback_ack_and_reopen(tmp_path):
    store = open_store(tmp_path)
    try:
        with store.transaction():
            first = store.publish(())
        with pytest.raises(RuntimeError, match="interrupted"):
            with store.transaction():
                store.publish(())
                assert store.pending_bytes == 4
                raise RuntimeError("interrupted")
        assert store.pending_bytes == 2
        store.ack(first)
        assert store.pending_bytes == 0
        with store.transaction():
            store.publish(())
    finally:
        store.close()
    reopened = open_store(tmp_path)
    try:
        assert reopened.pending_bytes == 2
    finally:
        reopened.close()


def test_capture_cannot_overwrite_unfinished_response(tmp_path):
    store = open_store(tmp_path)
    try:
        with store.transaction():
            store.capture(b'{"next_batch":"s1"}')
        with pytest.raises(LocalProtocolError, match="unfinished"):
            with store.transaction():
                store.capture(b'{"next_batch":"s2"}')
        assert store.input == (b'{"next_batch":"s1"}', {})
    finally:
        store.close()


def test_consumer_binding_and_store_lease(tmp_path):
    store = open_store(tmp_path)
    try:
        with pytest.raises(LocalProtocolError, match="lease"):
            open_store(tmp_path)
        with pytest.raises(LocalProtocolError, match="lease"):
            SqliteStore(USER, DEVICE, str(tmp_path))
    finally:
        store.close()
    with pytest.raises(LocalProtocolError, match="consumer"):
        open_store(tmp_path, consumer_id=UUID(int=7))
    with pytest.raises(LocalProtocolError, match="durable"):
        SqliteStore(USER, DEVICE, str(tmp_path))
    reopened = open_store(tmp_path)
    reopened.close()


@pytest.mark.parametrize("symlink_database", [False, True])
@pytest.mark.parametrize("database_name", [None, "devices/account.db"])
def test_adoption_preserves_effective_default_store_trust(
    tmp_path, symlink_database, database_name
):
    (tmp_path / "devices").mkdir()
    ordinary = DefaultStore(USER, DEVICE, str(tmp_path), database_name=database_name)
    account = OlmAccount()
    ordinary.save_account(account)
    devices = DeviceStore()
    for name in ("verified", "blacklisted", "ignored", "unset"):
        device = OlmDevice("@bob:example.org", name, OlmAccount().identity_keys)
        devices.add(device)
    ordinary.save_device_keys(devices)
    ordinary.verify_device(devices["@bob:example.org"]["verified"])
    ordinary.blacklist_device(devices["@bob:example.org"]["blacklisted"])
    ordinary.ignore_device(devices["@bob:example.org"]["ignored"])
    ordinary.database.close()
    if symlink_database:
        alias = Path(ordinary.database_path)
        target = tmp_path / "target" / alias.name
        target.parent.mkdir()
        alias.rename(target)
        symlink_or_skip(alias, target)

    store = open_store(
        tmp_path, database_name=database_name, source_store_class=DefaultStore
    )
    try:
        assert store.matrix.load_account().identity_keys == account.identity_keys
        loaded = store.matrix.load_device_keys()["@bob:example.org"]
        assert {name: device.trust_state for name, device in loaded.items()} == {
            "verified": TrustState.verified,
            "blacklisted": TrustState.blacklisted,
            "ignored": TrustState.ignored,
            "unset": TrustState.unset,
        }
    finally:
        store.close()


def test_wrong_pickle_key_does_not_adopt_existing_account(tmp_path):
    ordinary = SqliteStore(USER, DEVICE, str(tmp_path), pickle_key="correct")
    account = OlmAccount()
    ordinary.save_account(account)
    ordinary.database.close()
    with pytest.raises(LibolmPickleException):
        open_store(tmp_path, pickle_key="wrong")
    ordinary = SqliteStore(USER, DEVICE, str(tmp_path), pickle_key="correct")
    try:
        assert ordinary.load_account().identity_keys == account.identity_keys
        assert "NioDurableMeta" not in ordinary.database.get_tables()
    finally:
        ordinary.database.close()


def test_account_binding_survives_a_store_without_crypto_keys(tmp_path):
    store = open_store(tmp_path)
    database_name = store.path.name
    store.close()
    with pytest.raises(LocalProtocolError, match="account/device"):
        DurableStore(
            tmp_path,
            user_id="@different:example.org",
            device_id=DEVICE,
            consumer_id=CONSUMER,
            database_name=database_name,
        )


def test_reopen_rejects_unsupported_durable_version(tmp_path):
    with closing(open_store(tmp_path)) as store, store.transaction():
        store.database.execute_sql("UPDATE NioDurableMeta SET version = 2")
    with pytest.raises(LocalProtocolError, match="unsupported durable store version"):
        open_store(tmp_path)


def test_closed_matrix_store_cannot_reopen_without_ownership(tmp_path):
    store = open_store(tmp_path)
    store.close()
    with pytest.raises(LocalProtocolError, match="closed"):
        store.matrix.save_account(OlmAccount())


@pytest.mark.parametrize("store_class", [SqliteStore, DefaultStore])
def test_preexisting_ordinary_handle_cannot_write_after_adoption(tmp_path, store_class):
    ordinary = store_class(USER, DEVICE, str(tmp_path))
    account = OlmAccount()
    ordinary.save_account(account)
    ordinary.database.close()
    store = open_store(tmp_path, source_store_class=store_class)
    store.close()
    with pytest.raises(LocalProtocolError, match="durable"):
        ordinary.save_account(OlmAccount())
    reopened = open_store(tmp_path)
    try:
        assert reopened.matrix.load_account().identity_keys == account.identity_keys
    finally:
        reopened.close()


def test_preexisting_default_handle_cannot_change_trust_after_adoption(tmp_path):
    ordinary = DefaultStore(USER, DEVICE, str(tmp_path))
    ordinary.save_account(OlmAccount())
    device = OlmDevice("@bob:example.org", "BOB", OlmAccount().identity_keys)
    devices = DeviceStore()
    devices.add(device)
    ordinary.save_device_keys(devices)
    ordinary.database.close()
    store = open_store(tmp_path, source_store_class=DefaultStore)
    store.close()
    with pytest.raises(LocalProtocolError, match="adoption"):
        ordinary.verify_device(device)


def test_durable_writer_uses_stdlib_even_if_peewee_selects_another_driver(
    tmp_path, monkeypatch
):
    def connect(*args, **kwargs):
        pytest.fail("Durable writer must use stdlib SQLite")

    monkeypatch.setattr(
        peewee, "sqlite3", SimpleNamespace(connect=connect, Binary=sqlite3.Binary)
    )
    with closing(open_store(tmp_path)) as store:
        assert isinstance(store.database.connection(), sqlite3.Connection)


@pytest.mark.parametrize(
    "damage", [None, "DROP TABLE devicetruststate", "DROP INDEX devicekeys_account_id"]
)
def test_durable_reopen_writes_only_for_schema_repair(tmp_path, monkeypatch, damage):
    with closing(open_store(tmp_path)) as store:
        stream_id = store.stream_id
        if damage:
            store.database.execute_sql(damage)

    statements = []
    connect = _Database._connect

    def traced_connect(database):
        connection = connect(database)
        connection.set_trace_callback(statements.append)
        return connection

    monkeypatch.setattr(_Database, "_connect", traced_connect)
    with closing(open_store(tmp_path)) as reopened:
        assert reopened.stream_id == stream_id
        assert "PRAGMA journal_mode=WAL" not in statements
        assert ("BEGIN IMMEDIATE" in statements) == bool(damage)
        assert any(sql.startswith("CREATE ") for sql in statements) == bool(damage)
        assert sum("sqlite_master WHERE type='table'" in sql for sql in statements) == 1
        assert "devicetruststate" in reopened.database.get_tables()
        assert "devicekeys_account_id" in {
            index.name for index in reopened.database.get_indexes("devicekeys")
        }


def durable_ack(store):
    """Return the committed acknowledgement and batch count, as a crash leaves them."""
    return store.database.execute_sql(
        "SELECT acked_sequence,(SELECT COUNT(*) FROM NioDurableBatch) "
        "FROM NioDurableMeta"
    ).fetchone()


def trace(store):
    statements = []
    store.database.connection().set_trace_callback(statements.append)
    return statements


@pytest.mark.parametrize("writer", ["transaction", "close"])
def test_only_empty_batch_acknowledgement_joins_the_next_commit(tmp_path, writer):
    store = open_store(tmp_path / "store")
    try:
        with store.transaction():
            batch = store.publish((), completes_sync=True)
        statements = trace(store)
        store.ack(batch)
        assert "COMMIT" not in statements
        assert durable_ack(store) == (batch.sequence - 1, 1)
        assert (store.has_batches(), store.next_batch()) == (False, None)
        assert (store.acked_sequence, store.pending_bytes) == (batch.sequence, 0)
        # A process killed here leaves the batch for redelivery.
        shutil.copytree(tmp_path / "store", tmp_path / "killed")
        if writer == "transaction":
            with store.transaction():
                later = store.publish((message(),))
            assert statements.count("COMMIT") == 1
            assert store.next_batch() == later
            assert durable_ack(store) == (batch.sequence, 1)
    finally:
        store.close()
    reopened = open_store(tmp_path / "store")
    try:
        assert reopened.acked_sequence == batch.sequence
        assert reopened.has_batches() == (writer == "transaction")
        reopened.ack(batch)
    finally:
        reopened.close()
    killed = open_store(tmp_path / "killed")
    try:
        assert killed.acked_sequence == batch.sequence - 1
        assert killed.next_batch() == batch
        killed.ack(batch)
        assert killed.next_batch() is None
    finally:
        killed.close()


def test_acknowledgement_that_could_repeat_or_reorder_a_batch_commits_at_once(
    tmp_path,
):
    store = open_store(tmp_path)
    try:
        with store.transaction():
            empty = store.publish((), completes_sync=True)
            full = store.publish((message(),))
        statements = trace(store)
        # Another batch is queued: its delivery must not read the empty one.
        store.ack(empty)
        assert statements.count("COMMIT") == 1
        assert durable_ack(store) == (empty.sequence, 1)
        assert store.next_batch() == full
        # Redelivery of a batch with records would repeat them.
        store.ack(full)
        assert statements.count("COMMIT") == 2
        assert durable_ack(store) == (full.sequence, 0)
    finally:
        store.close()


def test_failed_transaction_keeps_a_deferred_acknowledgement_for_the_next(tmp_path):
    store = open_store(tmp_path)
    try:
        with store.transaction():
            batch = store.publish((), completes_sync=True)
        store.ack(batch)
        progress = store.progress_generation
        with pytest.raises(RuntimeError, match="interrupted"):
            with store.transaction():
                raise RuntimeError("interrupted")
        # The rollback kept the row, but this process never offers it again.
        assert durable_ack(store) == (batch.sequence - 1, 1)
        assert (store.acked_sequence, store.next_batch()) == (batch.sequence, None)
        assert (store.progress_generation, store.pending_bytes) == (progress, 0)
        with store.transaction():
            later = store.publish((), completes_sync=True)
        assert durable_ack(store) == (batch.sequence, 1)
        assert store.next_batch() == later
    finally:
        store.close()


def test_acknowledgement_inside_a_transaction_commits_with_it(tmp_path, monkeypatch):
    with closing(open_store(tmp_path)) as store:
        with store.transaction():
            batch = store.publish((), completes_sync=True)
        save_ack = store._save_ack

        def fail_ack(sequence):
            save_ack(sequence)
            raise RuntimeError("ack interrupted")

        with store.transaction():
            store.set_cursor("outer")
            with monkeypatch.context() as patch:
                patch.setattr(store, "_save_ack", fail_ack)
                with pytest.raises(RuntimeError, match="ack interrupted"):
                    store.ack(batch)
            assert store.next_batch() == batch
            assert store.acked_sequence == batch.sequence - 1
            assert store.cursor == "outer"
            store.ack(batch)
            later = store.publish((message(),))
        # Deferring here would leave the acknowledged row ahead of the new one.
        assert durable_ack(store) == (batch.sequence, 1)
        assert store.next_batch() == later


def test_transaction_timing_only_warns_after_slow_outermost_commits(
    tmp_path, monkeypatch, caplog
):
    caplog.set_level("INFO", logger=durable_store.__name__)
    with closing(open_store(tmp_path)) as store:
        now = 0.0
        monkeypatch.setattr(
            durable_store, "time", SimpleNamespace(monotonic=lambda: now)
        )
        with store.transaction(phase="fast"):
            store.set_cursor("s1")
        assert not caplog.records

        commit = store._writer._commit

        def slow_commit(conn):
            nonlocal now
            now += 0.125
            return commit(conn)

        monkeypatch.setattr(store._writer, "_commit", slow_commit)
        with store.transaction(phase="prepare"):
            with store.transaction(phase="nested"):
                store.set_cursor("s2")
                now += 0.0625
        with store.transaction(phase="crypto"):
            assert store.cursor == "s2"
        with pytest.raises(RuntimeError, match="rollback"):
            with store.transaction(phase="rollback"):
                now += 1
                raise RuntimeError("rollback")
        assert caplog.messages == [
            "Slow durable transaction: phase=prepare total_ms=187.5 commit_ms=125.0 wrote=True",
            "Slow durable transaction: phase=crypto total_ms=125.0 commit_ms=125.0 wrote=False",
        ]
        assert [record.levelname for record in caplog.records] == ["WARNING", "WARNING"]


def held_commit(monkeypatch, store, error=None):
    """Hold the next native commit without blocking the asyncio thread."""
    started, release, calls = threading.Event(), threading.Event(), []
    commit = store._writer._commit

    def hold(conn):
        calls.append(threading.current_thread())
        if len(calls) == 1:
            started.set()
            assert release.wait(5), "test did not release writer"
            if error is not None:
                raise error
        commit(conn)

    monkeypatch.setattr(store._writer, "_commit", hold)
    return started, release, calls


def fail_commit(monkeypatch, store, error):
    calls = []

    def fail(conn):
        calls.append(conn)
        raise error

    monkeypatch.setattr(store._writer, "_commit", fail)
    return calls


async def publish(store, records=()):
    async with store.async_transaction():
        return store.publish(records)


def test_writer_start_failure_releases_store_lease(tmp_path, monkeypatch):
    start = threading.Thread.start

    def fail_writer_start(thread):
        if thread.name == "nio-sqlite-writer":
            raise RuntimeError("can't start new thread")
        start(thread)

    with monkeypatch.context() as startup:
        startup.setattr(threading.Thread, "start", fail_writer_start)
        with pytest.raises(RuntimeError, match="can't start new thread"):
            open_store(tmp_path)

    open_store(tmp_path).close()


@pytest.mark.parametrize("when", ["unstarted", "late", "started"])
def test_interrupted_writer_start_does_not_strand_initialization(
    tmp_path, monkeypatch, when
):
    start, wait = threading.Thread.start, _WriteJob.wait
    interrupted = []

    def interrupt_first_writer(thread):
        if thread.name == "nio-sqlite-writer" and not interrupted:
            interrupted.append(thread)
            if when == "started":
                start(thread)
            raise KeyboardInterrupt
        start(thread)

    def bounded_wait(job):
        assert job.done.wait(2), "no writer accepted the job"
        wait(job)

    with monkeypatch.context() as startup:
        startup.setattr(threading.Thread, "start", interrupt_first_writer)
        startup.setattr(_WriteJob, "wait", bounded_wait)
        with pytest.raises(KeyboardInterrupt):
            open_store(tmp_path)

    (worker,) = interrupted
    with closing(open_store(tmp_path)):
        if when == "late":
            start(worker)
            worker.join(2)
        assert not worker.is_alive()


@pytest.mark.parametrize("startup", [False, True], ids=["save-account", "schema"])
def test_standalone_commit_failure_preserves_sqlite_error(
    tmp_path, monkeypatch, startup
):
    error = sqlite3.OperationalError("disk I/O error")

    def fail_commit(conn):
        assert conn.in_transaction
        raise error

    with monkeypatch.context() as patch:
        if startup:
            patch.setattr(_SqliteWriter, "_commit", staticmethod(fail_commit))
            with pytest.raises(sqlite3.OperationalError) as failure:
                open_store(tmp_path)
        else:
            with closing(open_store(tmp_path)) as store:
                patch.setattr(store._writer, "_commit", fail_commit)
                with pytest.raises(sqlite3.OperationalError) as failure:
                    store.matrix.save_account(OlmAccount())
                assert store.database.is_closed() and store._lease.fd < 0
    assert failure.value is error
    with closing(open_store(tmp_path)) as reopened:
        assert reopened.matrix.load_account() is None


@pytest.mark.asyncio
async def test_commit_serializes_async_bodies_even_if_waiters_cancel(
    tmp_path, monkeypatch
):
    store = open_store(tmp_path)
    started, release, calls = held_commit(monkeypatch, store)
    bodies = []
    errors = []

    async def write(cursor):
        async with store.async_transaction(on_body_error=lambda: errors.append(cursor)):
            bodies.append(cursor)
            store.set_cursor(cursor)

    first = asyncio.create_task(write("s1"))
    try:
        assert await asyncio.to_thread(started.wait, 5)
        entering = asyncio.create_task(write("cancelled"))
        second = asyncio.create_task(write("s2"))
        await asyncio.sleep(0)
        assert bodies == ["s1"]
        # Cancel one task in __aenter__ and one in __aexit__.
        for task in (entering, first):
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert store._committing is not None
        release.set()
        await asyncio.wait_for(second, 5)
        assert not errors and bodies == ["s1", "s2"]
        assert calls == [store._writer._thread] * 2
        assert not store.database.in_transaction()
        assert store.cursor == "s2"
    finally:
        release.set()
        await store.aclose()
    with closing(open_store(tmp_path)) as reopened:
        assert reopened.cursor == "s2"


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_cancelled_commit_failure_rolls_back_and_is_reported_on_close(
    tmp_path, monkeypatch, asynchronous
):
    store = open_store(tmp_path)
    worker = store._writer._thread
    error = sqlite3.OperationalError("disk I/O error")
    started, release, _ = held_commit(monkeypatch, store, error)
    closed_connection = []
    store.on_failure = lambda: closed_connection.append(store.database.is_closed())
    task = asyncio.create_task(publish(store, (message(),)))
    try:
        assert await asyncio.to_thread(started.wait, 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        release.set()
    with pytest.raises(sqlite3.OperationalError) as failure:
        if asynchronous:
            await store.aclose()
        else:
            store.close()
    assert error is failure.value
    assert closed_connection == [True] and not worker.is_alive() and store._lease.fd < 0
    await store.aclose()
    with closing(open_store(tmp_path)) as reopened:
        assert reopened.next_batch() is None


@pytest.mark.parametrize("failed", [False, True])
@pytest.mark.parametrize("loop_state", ["closed", "stopped"])
def test_aclose_settles_commit_after_submitting_loop_stops(
    tmp_path, monkeypatch, failed, loop_state
):
    store = open_store(tmp_path)
    connection = store.database.connection()
    error = sqlite3.OperationalError("disk I/O error") if failed else None
    started, release, _ = held_commit(monkeypatch, store, error)

    async def submit():
        task = asyncio.create_task(publish(store, (message(),)))
        assert await asyncio.to_thread(started.wait, 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    async def close_from_new_loop():
        task = asyncio.create_task(store.aclose())
        await asyncio.sleep(0)
        assert not task.done() and store._lease.fd >= 0
        release.set()
        if error is None:
            await task
        else:
            with pytest.raises(sqlite3.OperationalError) as failure:
                await task
            assert failure.value is error

    try:
        with asyncio.Runner() as runner:
            loop_errors = []
            runner.get_loop().set_exception_handler(
                lambda _, context: loop_errors.append(context)
            )
            runner.run(submit())
            if loop_state == "stopped":
                asyncio.run(close_from_new_loop())
                assert store._committing is None
                runner.run(asyncio.sleep(0))  # Run the original settlement callback.
                assert not loop_errors
        if loop_state == "closed":
            asyncio.run(close_from_new_loop())
    finally:
        release.set()
        store.close()
    assert store._lease.fd < 0
    with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
        connection.execute("SELECT 1")
    with closing(open_store(tmp_path)) as reopened:
        assert (reopened.next_batch() is None) is failed


@pytest.mark.parametrize("failed", [False, True])
def test_sync_settlement_completes_a_waiter_on_a_paused_loop(
    tmp_path, monkeypatch, failed
):
    error = sqlite3.OperationalError("disk I/O error") if failed else None
    with closing(open_store(tmp_path)) as store, asyncio.Runner(debug=True) as runner:
        started, release, _ = held_commit(monkeypatch, store, error)
        loop_errors = []
        runner.get_loop().set_exception_handler(
            lambda _, context: loop_errors.append(context)
        )

        async def submit():
            writing = asyncio.create_task(publish(store, (message(),)))
            assert await asyncio.to_thread(started.wait, 5)
            return writing

        try:
            writing = runner.run(submit())
        finally:
            release.set()
        assert not writing.done()
        if failed:
            with pytest.raises(sqlite3.OperationalError) as failure:
                store.database.connection()
            assert failure.value is error
        else:
            store.database.connection()
        assert store._committing is None

        async def resume():
            return await asyncio.wait_for(writing, 5)

        if failed:
            with pytest.raises(sqlite3.OperationalError) as failure:
                runner.run(resume())
            assert failure.value is error
        else:
            assert runner.run(resume()) == store.next_batch()
        assert not loop_errors


@pytest.mark.asyncio
async def test_aclose_settles_an_interrupted_sync_commit(tmp_path, monkeypatch):
    with closing(open_store(tmp_path)) as store:
        _, release, _ = held_commit(monkeypatch, store)
        submit = store._writer.submit

        def interrupt_wait():
            raise KeyboardInterrupt

        def submit_with_interrupted_wait(conn, sql, settle=None):
            job = submit(conn, sql, settle)
            if sql == "COMMIT":
                assert job.future is None
                patch.setattr(job.done, "wait", interrupt_wait)
            return job

        try:
            with monkeypatch.context() as patch:
                patch.setattr(store._writer, "submit", submit_with_interrupted_wait)
                with pytest.raises(KeyboardInterrupt), store.transaction():
                    store.set_cursor("kept")
            assert store._committing is not None and store._lease.fd >= 0
        finally:
            release.set()
        await store.aclose()
        assert store._lease.fd < 0 and store.database.is_closed()
    with closing(open_store(tmp_path)) as reopened:
        assert reopened.cursor == "kept"


@pytest.mark.asyncio
@pytest.mark.parametrize("failed", [False, True], ids=["committed", "failed"])
async def test_aclose_settles_an_interrupted_standalone_commit(
    tmp_path, monkeypatch, failed
):
    error = sqlite3.OperationalError("disk I/O error") if failed else None
    account = OlmAccount()
    with closing(open_store(tmp_path)) as store:
        with store.transaction():
            batch = store.publish(())
        store.ack(batch)
        observed = []
        store.on_commit = lambda: observed.append(True)
        statements = trace(store)
        started, release, _ = held_commit(monkeypatch, store, error)
        submit = store._writer.submit

        def interrupt_wait():
            assert started.wait(5)
            raise KeyboardInterrupt

        def submit_with_interrupted_wait(conn, sql, settle=None):
            job = submit(conn, sql, settle)
            if sql == "COMMIT":
                patch.setattr(job.done, "wait", interrupt_wait)
            return job

        try:
            with monkeypatch.context() as patch:
                patch.setattr(store._writer, "submit", submit_with_interrupted_wait)
                with pytest.raises(KeyboardInterrupt):
                    store.matrix.save_account(account)
            assert "ROLLBACK" not in statements
            assert (
                not store.database.in_transaction()
            )  # Peewee already popped its transaction.
            assert store._committing is not None and not store._committing.done.is_set()
        finally:
            release.set()
        if failed:
            with pytest.raises(sqlite3.OperationalError) as failure:
                await store.aclose()
            assert failure.value is error
        else:
            await store.make_durable()
            assert store._deferred_ack == batch.sequence and not observed
            await store.aclose()
        assert store._lease.fd < 0 and store.database.is_closed()
    with closing(open_store(tmp_path)) as reopened:
        saved = reopened.matrix.load_account()
        if failed:
            assert saved is None and reopened.next_batch() == batch
        else:
            assert saved.identity_keys == account.identity_keys
            assert reopened.next_batch() is None


@pytest.mark.asyncio
async def test_aclose_keeps_lease_when_waiting_for_commit_fails(tmp_path, monkeypatch):
    store = open_store(tmp_path)
    started, release, _ = held_commit(monkeypatch, store)
    writing = asyncio.create_task(publish(store))

    def fail_wait(job):
        raise RuntimeError("cannot wait for commit")

    try:
        assert await asyncio.to_thread(started.wait, 5)
        with monkeypatch.context() as patch:
            patch.setattr(_WriteJob, "completion", fail_wait)
            with pytest.raises(RuntimeError, match="cannot wait for commit"):
                await store.aclose()
        assert store._committing is not None
        assert not store.database.is_closed() and store._lease.fd >= 0
    finally:
        release.set()
        await writing
        await store.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_native_close_failure_keeps_connection_and_lease_for_retry(
    tmp_path, monkeypatch, asynchronous
):
    class FailingClose(sqlite3.Connection):
        def close(self):
            if fail:
                raise sqlite3.OperationalError("close failed")
            super().close()

    fail = True
    connect = sqlite3.connect
    with monkeypatch.context() as patch:
        patch.setattr(
            sqlite3, "connect", lambda *a, **kw: connect(*a, **kw, factory=FailingClose)
        )
        store = open_store(tmp_path)
    connection = store.database.connection()
    try:
        with pytest.raises(sqlite3.OperationalError, match="close failed"):
            if asynchronous:
                await store.aclose()
            else:
                store.close()
        assert store.database.connection() is connection
        with pytest.raises(LocalProtocolError, match="lease"):
            open_store(tmp_path)
    finally:
        fail = False
        await store.aclose()
    with closing(open_store(tmp_path)):
        pass


@pytest.mark.asyncio
async def test_sync_orm_and_ack_settle_commit_without_loop_callback(
    tmp_path, monkeypatch
):
    with (
        closing(open_store(tmp_path / "first")) as first,
        closing(open_store(tmp_path / "second")) as second,
    ):
        account, other = OlmAccount(), OlmAccount()
        second.matrix.save_account(other)
        started, release, calls = held_commit(monkeypatch, first)

        async def write():
            async with first.async_transaction():
                first.matrix.save_account(account)
                return first.publish((message(),))

        writing = asyncio.create_task(write())
        try:
            assert await asyncio.to_thread(started.wait, 5)
            assert second.matrix.load_account().identity_keys == other.identity_keys
            # Settle synchronously without giving call_soon_threadsafe a turn.
            release.set()
            first.matrix.save_encrypted_rooms({"!first:test"})
            assert first._committing is None and not first.database.in_transaction()
            assert first.matrix.load_account().identity_keys == account.identity_keys
            assert second.matrix.load_encrypted_rooms() == set()
            first.ack(first.next_batch())
            assert first.next_batch() is None
            assert calls == [first._writer._thread] * 3
        finally:
            release.set()
            await writing


@pytest.mark.asyncio
async def test_close_refuses_active_body_but_waits_for_commit_and_connection_close(
    tmp_path, monkeypatch
):
    closing_conn, release_conn = threading.Event(), threading.Event()

    class HeldClose(sqlite3.Connection):
        def close(self):
            assert threading.current_thread().name == "nio-sqlite-writer"
            closing_conn.set()
            assert release_conn.wait(5)
            super().close()

    connect = sqlite3.connect
    monkeypatch.setattr(
        sqlite3, "connect", lambda *args, **kw: connect(*args, **kw, factory=HeldClose)
    )
    store = open_store(tmp_path)
    monkeypatch.undo()
    started, release, _ = held_commit(monkeypatch, store)
    worker = store._writer._thread

    async def write():
        async with store.async_transaction():
            store.set_cursor("s1")
            for close in (store.aclose, store.close):
                with pytest.raises(
                    peewee.OperationalError, match="transaction is open"
                ):
                    result = close()
                    if result is not None:
                        await result

    writing = asyncio.create_task(write())
    try:
        assert await asyncio.to_thread(started.wait, 5)
        closing_task = asyncio.create_task(store.aclose())
        await asyncio.sleep(0)
        assert not closing_task.done() and store._lease.fd >= 0
        release.set()
        await writing
        assert await asyncio.to_thread(closing_conn.wait, 5)
        with pytest.raises(LocalProtocolError, match="lease"):
            open_store(tmp_path)
        assert worker.is_alive()
        closing_task.cancel()
        await asyncio.sleep(0)
        assert not closing_task.done() and store._lease.fd >= 0
        release_conn.set()
        with pytest.raises(asyncio.CancelledError):
            await closing_task
        assert store._lease.fd < 0
    finally:
        release.set()
        release_conn.set()
        await store.aclose()
    assert not worker.is_alive() and store._lease.fd < 0
    with closing(open_store(tmp_path)) as reopened:
        assert reopened.cursor == "s1"


@pytest.mark.asyncio
async def test_nested_rollback_invalidates_projection_and_intent_caches(tmp_path):
    store = open_store(tmp_path)
    try:
        async with store.async_transaction():
            store.save_local_intent({"operation_id": "kept"}, create=True)
            store.set_cursor("kept")
            with pytest.raises(ValueError, match="nested"):
                async with store.async_transaction():
                    store.set_cursor("discarded")
                    store.delete_local_intent()
                    raise ValueError("nested rollback")
            assert store.cursor == "kept"
            assert store.read_local_intent() == {"operation_id": "kept"}
        assert store.cursor == "kept"
    finally:
        await store.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_close_reports_commit_failure_flushing_deferred_ack(
    tmp_path, monkeypatch, asynchronous
):
    store = open_store(tmp_path)
    batch = await publish(store)
    store.ack(batch)
    assert store._deferred_ack == batch.sequence
    error = sqlite3.OperationalError("disk I/O error")
    _, release, _ = held_commit(monkeypatch, store, error)
    release.set()
    with pytest.raises(sqlite3.OperationalError) as failure:
        if asynchronous:
            await store.aclose()
        else:
            store.close()
    assert error is failure.value
    assert store.database.is_closed() and store._lease.fd < 0
    with closing(open_store(tmp_path)) as reopened:
        assert reopened.next_batch() == batch
