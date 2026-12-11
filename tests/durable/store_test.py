"""Crash boundaries and ownership of the compact durable store."""

import asyncio
import errno
import gc
import os
import shutil
import sqlite3
import stat
import threading
import weakref
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import peewee
import pytest
from vodozemac import LibolmPickleException

from nio.crypto import DeviceStore, OlmAccount, OlmDevice, TrustState
from nio.durable import store as durable_store
from nio.durable._wal import WalSyncer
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
        alias.symlink_to(target)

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
    store.close()
    with pytest.raises(LocalProtocolError, match="account/device"):
        DurableStore(
            tmp_path,
            user_id="@different:example.org",
            device_id=DEVICE,
            consumer_id=CONSUMER,
            database_name=f"{USER}_{DEVICE}.db",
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

        commit = store.database.commit

        def slow_commit():
            nonlocal now
            now += 0.125
            return commit()

        monkeypatch.setattr(store.database, "commit", slow_commit)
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


def synchronous(store):
    return store.database.execute_sql("PRAGMA synchronous").fetchone()[0]


def commit_unsynced(store, records=()):
    """Leave one commit's fsync to make_durable(), as the sync loop does."""
    if not store._wal.ready:
        # SQLite creates the WAL with its first commit at the latest.
        with store.transaction():
            store.set_cursor("s0")
    with store.transaction(sync_later=True):
        store.publish(records)
    assert store._wal.synced < store._wal.commits


def recorded_fsyncs(monkeypatch):
    """Record each fsync's inode and whether it ran on the event loop's thread."""
    synced = []
    fsync = os.fsync

    def record(fd):
        on_loop = threading.current_thread() is threading.main_thread()
        synced.append((os.fstat(fd).st_ino, on_loop))
        fsync(fd)

    monkeypatch.setattr(os, "fsync", record)
    return synced


def held_fsync(monkeypatch, error=None):
    """Hold the first WAL fsync until released; each then syncs or raises error."""
    started, release, calls = threading.Event(), threading.Event(), []
    fsync = os.fsync

    def hold(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            return fsync(fd)
        calls.append(fd)
        started.set()
        assert release.wait(5)
        if error is not None:
            raise error
        return fsync(fd)

    monkeypatch.setattr(os, "fsync", hold)
    return started, release, calls


@pytest.mark.asyncio
async def test_sync_later_commits_share_off_loop_fsyncs_of_one_held_descriptor(
    tmp_path, monkeypatch
):
    with closing(open_store(tmp_path)) as store:
        with store.transaction():
            assert synchronous(store) == 2
            store.set_cursor("s0")
        held = store._wal._fd
        assert held is not None
        with store.transaction(sync_later=True):
            assert synchronous(store) == 1
            store.publish((message(),))
        with store.transaction(sync_later=True):
            store.publish(())
        assert synchronous(store) == 2
        synced = recorded_fsyncs(monkeypatch)
        opened = []
        os_open = os.open
        monkeypatch.setattr(
            os,
            "open",
            lambda path, *a, **k: opened.append(path) or os_open(path, *a, **k),
        )
        await store.make_durable()
        await store.make_durable()
        # One fsync off the loop covers both commits; the first also syncs
        # the WAL's directory entry.
        wal = os.stat(f"{store.path}-wal").st_ino
        assert synced == [(os.stat(store.path.parent).st_ino, False), (wal, False)]
        with store.transaction(sync_later=True):
            store.publish(())
        await store.make_durable()
        assert synced[2:] == [(wal, False)]
        # Every fsync used the descriptor held since before those commits.
        assert store._wal._fd == held and opened == [str(store.path.parent)]


def test_commits_keep_their_fsync_until_the_wal_is_held_open(tmp_path, monkeypatch):
    with monkeypatch.context() as opening:
        # As when SQLite has not created the WAL by the end of open.
        opening.setattr(WalSyncer, "open", lambda self: None)
        store = open_store(tmp_path)
    with closing(store):
        assert not store._wal.ready
        with store.transaction(sync_later=True):
            assert synchronous(store) == 2
            store.publish(())
        # That commit synced itself, and the WAL it wrote is held open since.
        assert store._wal.ready and store._wal.commits == 0
        with store.transaction(sync_later=True):
            assert synchronous(store) == 1
            store.publish(())
        assert store._wal.commits == 1


@pytest.mark.asyncio
async def test_make_durable_returns_only_when_nothing_is_left_to_sync(
    tmp_path, monkeypatch
):
    with closing(open_store(tmp_path)) as store:
        commit_unsynced(store, (message(),))
        started, release, calls = held_fsync(monkeypatch)
        first = asyncio.create_task(store.make_durable())
        assert await asyncio.to_thread(started.wait, 5)
        # A commit lands while the WAL fsync is in flight.
        with store.transaction(sync_later=True):
            store.publish((message("$two"),))
        second = asyncio.create_task(store.make_durable())
        release.set()
        await first
        assert store._wal.synced == store._wal.commits
        await second
        assert len(calls) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("waiter", ["awaited", "cancelled", "closed"])
async def test_a_failed_wal_fsync_closes_the_store_and_reports_it(
    tmp_path, monkeypatch, waiter
):
    store = open_store(tmp_path)
    failures = []
    store.on_failure = lambda: failures.append(store._closed)
    reported = []
    asyncio.get_running_loop().set_exception_handler(
        lambda _, context: reported.append(context["message"])
    )
    commit_unsynced(store)
    started, release, _ = held_fsync(monkeypatch, OSError(errno.EIO, "lost write"))
    sync = asyncio.create_task(store.make_durable())
    assert await asyncio.to_thread(started.wait, 5)
    flush = weakref.ref(store._wal._flush)
    if waiter == "cancelled":
        # The outcome still reaches the store without a waiter.
        sync.cancel()
        await asyncio.gather(sync, return_exceptions=True)
        release.set()
        async with asyncio.timeout(5):
            while not failures:
                await asyncio.sleep(0.001)
    elif waiter == "closed":
        release.set()
        # close() joins the worker before the loop settles its fsync, and
        # reports the failure without taking it from the waiter.
        with pytest.raises(OSError, match="lost write"):
            store.close()
        assert store._lease.fd < 0 and failures == [True]
        with pytest.raises(OSError, match="lost write"):
            await sync
    else:
        release.set()
        with pytest.raises(OSError, match="lost write"):
            await sync
    monkeypatch.undo()
    assert failures == [True] and store._wal._fd is None
    # No later fsync may certify the lost write. Report it on explicit close
    # only if neither a waiter nor an earlier close received it.
    with pytest.raises(LocalProtocolError, match="closed"):
        await store.make_durable()
    if waiter == "cancelled":
        with pytest.raises(OSError, match="lost write"):
            store.close()
    assert store.close() is None
    open_store(tmp_path).close()
    # Neither settling after close nor an unobserved fsync exception should
    # get reported to the event loop (including after the future is collected).
    del store, sync
    # The loop holds the task that woke this one until it runs the next.
    await asyncio.sleep(0)
    gc.collect()
    assert flush() is None
    # Python 3.14 can log the failure in shield() when its waiter was cancelled.
    assert not [
        text for text in reported if text != "OSError exception in shielded future"
    ]


@pytest.mark.parametrize("failed", [False, True])
def test_close_syncs_what_a_reader_kept_from_its_checkpoint(
    tmp_path, monkeypatch, failed
):
    store = open_store(tmp_path)
    failures = []
    store.on_failure = lambda: failures.append(store._lease.fd)
    with closing(sqlite3.connect(store.path)) as reader:
        commit_unsynced(store, (message(),))
        wal = os.stat(f"{store.path}-wal").st_ino
        # An open read transaction keeps close() from checkpointing the WAL.
        reader.execute("BEGIN")
        reader.execute("SELECT COUNT(*) FROM NioDurableBatch").fetchone()
        synced = []
        fsync = os.fsync

        def sync(fd):
            synced.append(os.fstat(fd).st_ino)
            if failed:
                raise OSError(errno.EIO, "lost write")
            fsync(fd)

        monkeypatch.setattr(os, "fsync", sync)
        if failed:
            with pytest.raises(OSError, match="lost write"):
                store.close()
        else:
            store.close()
        monkeypatch.undo()
        assert wal in synced
        # Everything is released either way, and the failure is reported once,
        # to the caller and, after the release, to on_failure.
        assert store._closed and store.database.is_closed()
        assert store._wal._fd is None and store._lease.fd < 0
        store.close()
        assert failures == ([-1] if failed else [])
        open_store(tmp_path).close()


def test_close_inside_a_transaction_releases_nothing(tmp_path):
    store = open_store(tmp_path)
    with store.transaction():
        store.set_cursor("s1")
        with pytest.raises(peewee.OperationalError, match="transaction is open"):
            store.close()
        # The lease outlives the connection, which no other owner may share.
        with pytest.raises(LocalProtocolError, match="lease"):
            open_store(tmp_path)
    # Nothing was released: the store works on, and closes when asked again.
    commit_unsynced(store)
    store.close()
    assert store._closed and store.database.is_closed() and store._lease.fd < 0
    open_store(tmp_path).close()


@pytest.mark.asyncio
async def test_close_joins_a_cancelled_wal_fsync_before_releasing_the_lease(
    tmp_path, monkeypatch
):
    store = open_store(tmp_path)
    commit_unsynced(store)
    started = threading.Event()
    wal_closing = threading.Event()
    lease_held = threading.Event()
    workers = []
    fsync = os.fsync
    wal_close = store._wal.close

    def signal_close(*args, **kwargs):
        wal_closing.set()
        return wal_close(*args, **kwargs)

    def hold(fd):
        workers.append(threading.current_thread())
        if not started.is_set():
            started.set()
            assert wal_closing.wait(5)
            # close() is joining this worker: the lease still covers its WAL.
            with pytest.raises(LocalProtocolError, match="lease"):
                open_store(tmp_path)
            lease_held.set()
        fsync(fd)

    monkeypatch.setattr(store._wal, "close", signal_close)
    monkeypatch.setattr(os, "fsync", hold)
    sync = asyncio.create_task(store.make_durable())
    assert await asyncio.to_thread(started.wait, 5)
    sync.cancel()
    await asyncio.gather(sync, return_exceptions=True)
    worker = store._wal._thread
    assert worker is not None and worker.is_alive()
    store.close()
    assert lease_held.is_set() and not worker.is_alive()
    seen = len(workers)
    with closing(open_store(tmp_path)) as reopened:
        # The old store's settled fsync reaches the loop only now.
        await asyncio.sleep(0)
        commit_unsynced(reopened)
        await reopened.make_durable()
        assert reopened._wal.synced == reopened._wal.commits
        # Only the new owner's worker synced the reopened store's WAL.
        assert len(workers) > seen and worker not in workers[seen:]


@pytest.mark.asyncio
async def test_a_reopened_store_syncs_an_inherited_wal_before_its_first_effect(
    tmp_path, monkeypatch
):
    killed = open_store(tmp_path / "killed")
    commit_unsynced(killed, (message(),))
    # A process killed here leaves its WAL and the commits in it.
    shutil.copytree(tmp_path / "killed", tmp_path / "store")
    killed.close()
    with closing(open_store(tmp_path / "store")) as store:
        assert (store._wal.synced, store._wal.commits) == (0, 1)
        synced = recorded_fsyncs(monkeypatch)
        await store.make_durable()
        assert synced == [
            (os.stat(store.path.parent).st_ino, False),
            (os.stat(f"{store.path}-wal").st_ino, False),
        ]
    monkeypatch.undo()
    with closing(open_store(tmp_path / "store")) as clean:
        # A clean close left no WAL, so nothing is owed.
        assert clean._wal.commits == 0


def test_an_inherited_wal_that_cannot_be_held_open_fails_the_open(
    tmp_path, monkeypatch
):
    killed = open_store(tmp_path / "killed")
    commit_unsynced(killed, (message(),))
    shutil.copytree(tmp_path / "killed", tmp_path / "store")
    killed.close()
    os_open = os.open

    def exhausted(path, *args, **kwargs):
        if str(path).endswith("-wal"):
            raise OSError(errno.EMFILE, "too many open files")
        return os_open(path, *args, **kwargs)

    with monkeypatch.context() as descriptors:
        descriptors.setattr(os, "open", exhausted)
        # Nothing else would sync the commits a killed process left behind.
        with pytest.raises(OSError, match="too many open files"):
            open_store(tmp_path / "store")
        # A WAL of the store's own only keeps each commit's fsync.
        with closing(open_store(tmp_path / "fresh")) as fresh:
            with fresh.transaction(sync_later=True):
                assert synchronous(fresh) == 2
                fresh.publish(())
            assert not fresh._wal.ready and fresh._wal.commits == 0
    with closing(open_store(tmp_path / "store")) as store:
        # The failed open released the lease and lost nothing.
        assert store.next_batch() is not None
