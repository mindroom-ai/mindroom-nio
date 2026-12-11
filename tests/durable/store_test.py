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
from vodozemac import LibolmPickleException

from nio.crypto import DeviceStore, OlmAccount, OlmDevice, TrustState
from nio.durable import store as durable_store
from nio.durable._wal import sqlite_supports_offloop_checkpoint
from nio.durable.model import RecordKind, SyncRecord
from nio.durable.store import DurableStore, _Database
from nio.exceptions import LocalProtocolError
from nio.store import DefaultStore, SqliteStore

USER = "@alice:example.org"
DEVICE = "ALICE"
CONSUMER = UUID("4f840c4b-c85c-4fb1-b153-0dcefe4361eb")
requires_offloop_checkpoint = pytest.mark.skipif(
    not sqlite_supports_offloop_checkpoint(sqlite3.sqlite_version_info),
    reason="off-loop checkpoints require the SQLite WAL-reset fix",
)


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
def test_adoption_preserves_effective_default_store_trust(tmp_path, symlink_database):
    ordinary = DefaultStore(USER, DEVICE, str(tmp_path))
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

    store = open_store(tmp_path, source_store_class=DefaultStore)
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


@pytest.mark.parametrize(
    ("version", "supported"),
    [
        ((3, 44, 5), False),
        ((3, 44, 6), True),
        ((3, 45, 0), False),
        ((3, 50, 6), False),
        ((3, 50, 7), True),
        ((3, 51, 0), False),
        ((3, 51, 2), False),
        ((3, 51, 3), True),
        ((3, 54, 0), True),
    ],
)
def test_sqlite_supports_offloop_checkpoint(version, supported):
    assert sqlite_supports_offloop_checkpoint(version) is supported


def test_durable_writer_uses_full_synchronous_on_open_and_reopen(tmp_path):
    for _ in range(2):
        store = open_store(tmp_path)
        try:
            assert store.database.execute_sql("PRAGMA synchronous").fetchone()[0] == 2
            assert (
                store.database.execute_sql("PRAGMA journal_mode").fetchone()[0] == "wal"
            )
            if sqlite_supports_offloop_checkpoint(sqlite3.sqlite_version_info):
                assert store.database.pragma("wal_autocheckpoint") == 16000
                assert store.database.pragma("journal_size_limit") == 4 * 1024 * 1024
        finally:
            store.close()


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


def test_checkpoint_scheduling_failure_does_not_invalidate_committed_state(
    tmp_path, monkeypatch, caplog
):
    calls = []
    with closing(open_store(tmp_path)) as store:

        def fail(wrote):
            calls.append(
                (store._transaction_depth, store.database.in_transaction(), wrote)
            )
            raise OSError("path must not be logged")

        monkeypatch.setattr(store._checkpointer, "schedule", fail)
        state = store._state()
        with store.transaction():
            store.set_cursor("s1")
        assert calls == [(0, False, True)]
        assert store._state() is state
        assert store.cursor == "s1"
        assert caplog.messages == ["Could not schedule durable WAL checkpoint"]
    with closing(open_store(tmp_path)) as reopened:
        assert reopened.cursor == "s1"


def write_input(store, size):
    with store.transaction():
        store.finish_input()
        store.capture(b"x" * size)


def test_unpatched_sqlite_keeps_default_checkpointing(tmp_path, monkeypatch):
    monkeypatch.setattr(sqlite3, "sqlite_version_info", (3, 51, 2))
    with closing(sqlite3.connect(":memory:")) as default:
        autocheckpoint = default.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
        size_limit = default.execute("PRAGMA journal_size_limit").fetchone()[0]
    with closing(open_store(tmp_path)) as store:
        assert store.database.pragma("wal_autocheckpoint") == autocheckpoint
        assert store.database.pragma("journal_size_limit") == size_limit
        # Do not run a real checkpoint on an unpatched build if the guard regresses.
        monkeypatch.setattr(store._checkpointer, "_run", lambda: None)
        write_input(store, 5 * 1024 * 1024)
        assert Path(f"{store.path}-wal").stat().st_size > 4 * 1024 * 1024
        assert store._checkpointer._thread is None


@requires_offloop_checkpoint
def test_passive_checkpoints_bound_wal_growth_across_resets(tmp_path):
    with closing(open_store(tmp_path)) as store:
        wal = Path(f"{store.path}-wal")
        sizes = []
        checkpoints = []
        for index in range(24):
            write_input(store, 1024 * 1024)
            sizes.append(wal.stat().st_size)
            if thread := store._checkpointer._thread:
                checkpoints.append(index)
                thread.join(5)
                assert not thread.is_alive()
        limit = 4 * 1024 * 1024
        assert len(checkpoints) >= 2
        assert limit < max(sizes) < 6 * 1024 * 1024
        assert sizes[checkpoints[0] + 1] <= limit


@requires_offloop_checkpoint
@pytest.mark.parametrize("change_cwd", [False, True])
def test_checkpoint_uses_the_leased_database_through_a_symlink(
    tmp_path, monkeypatch, change_cwd
):
    target = tmp_path / "target" / "durable.db"
    target.parent.mkdir()
    target.touch()
    alias = tmp_path / "alias.db"
    alias.symlink_to(target)
    monkeypatch.chdir(tmp_path)

    with closing(open_store(Path("."), database_name=alias.name)) as store:
        with pytest.raises(LocalProtocolError, match="lease"):
            open_store(target.parent, database_name=target.name)
        if change_cwd:
            monkeypatch.chdir(target.parent)
        write_input(store, 5 * 1024 * 1024)
        wal = Path(f"{target}-wal")
        assert wal.stat().st_size > 4 * 1024 * 1024
        thread = store._checkpointer._thread
        assert thread is not None
        thread.join(5)
        assert not thread.is_alive()
        with store.transaction():
            store.set_cursor("reset")
        assert wal.stat().st_size <= 4 * 1024 * 1024


def assert_checkpoint_backoff(store):
    for index in range(63):
        with store.transaction():
            store.set_cursor(f"s{index}")
        assert store._checkpointer._thread is None
    with store.transaction():
        pass  # The threshold counts writing commits only.
    assert store._checkpointer._thread is None


@requires_offloop_checkpoint
def test_pinned_reader_leaves_partial_checkpoint_and_backs_off(tmp_path, caplog):
    with closing(open_store(tmp_path)) as store:
        with store.transaction():
            store.set_cursor("pinned")
        with closing(sqlite3.connect(store.path, isolation_level=None)) as reader:
            reader.execute("BEGIN")
            assert reader.execute("SELECT cursor FROM NioDurableMeta").fetchone() == (
                "pinned",
            )
            write_input(store, store.database.pragma("page_size") * 4100)
            first = store._checkpointer._thread
            assert first is not None
            first.join(5)
            assert not first.is_alive()
            (checkpoint,) = [
                record
                for record in caplog.records
                if record.getMessage().startswith("Durable WAL checkpoint:")
            ]
            busy, log_frames, checkpointed_frames, elapsed_ms = checkpoint.args
            assert checkpoint.levelname == "WARNING"
            assert busy == 0  # PASSIVE backs off at the reader, without waiting for it.
            assert log_frames - checkpointed_frames >= 4000
            assert elapsed_ms >= 0

            assert_checkpoint_backoff(store)
        with store.transaction():
            store.set_cursor("retry")
        retry = store._checkpointer._thread
        assert retry is not None and retry is not first
        retry.join(5)
        assert not retry.is_alive()
        with store.transaction():
            store.set_cursor("reset")
        assert Path(f"{store.path}-wal").stat().st_size <= 4 * 1024 * 1024


@requires_offloop_checkpoint
@pytest.mark.parametrize(
    "result",
    [(1, -1, -1), None, sqlite3.OperationalError("checkpoint failed")],
    ids=["busy", "no-row", "error"],
)
def test_checkpoint_failure_backs_off(tmp_path, monkeypatch, result):
    def execute(sql):
        if sql == "PRAGMA wal_checkpoint(PASSIVE)":
            if isinstance(result, sqlite3.Error):
                raise result
            return SimpleNamespace(fetchone=lambda: result)

    with closing(open_store(tmp_path)) as store:
        monkeypatch.setattr(
            sqlite3,
            "connect",
            lambda *args, **kwargs: SimpleNamespace(
                execute=execute, close=lambda: None, interrupt=lambda: None
            ),
        )
        write_input(store, 5 * 1024 * 1024)
        first = store._checkpointer._thread
        assert first is not None
        first.join(5)
        assert not first.is_alive()
        assert_checkpoint_backoff(store)
        with store.transaction():
            store.set_cursor("retry")
        assert store._checkpointer._thread not in (None, first)


@requires_offloop_checkpoint
@pytest.mark.parametrize("late_start", [False, True], ids=["unstarted", "late-start"])
def test_close_after_checkpoint_start_interrupt(tmp_path, monkeypatch, late_start):
    worker = None

    def interrupted_start(thread):
        nonlocal worker
        worker = thread
        raise KeyboardInterrupt

    size = 5 * 1024 * 1024
    with closing(open_store(tmp_path)) as store:
        with monkeypatch.context() as startup:
            startup.setattr(threading.Thread, "start", interrupted_start)
            with pytest.raises(KeyboardInterrupt):
                write_input(store, size)
    assert store.database.is_closed()
    assert worker is not None

    with closing(open_store(tmp_path)) as reopened:
        assert reopened.input == (b"x" * size, {})
        if late_start:
            paths = []
            connect = sqlite3.connect

            def track_connect(path, **kwargs):
                paths.append(path)
                return connect(path, **kwargs)

            monkeypatch.setattr(sqlite3, "connect", track_connect)
            # Model a native thread that was not yet joinable at close().
            worker.start()
            worker.join(5)
            assert not worker.is_alive()
            assert paths == []


@requires_offloop_checkpoint
@pytest.mark.asyncio
@pytest.mark.parametrize("interrupt_start", [False, True])
async def test_checkpoint_allows_loop_progress_and_closes_before_lease_release(
    tmp_path, monkeypatch, caplog, interrupt_start
):
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    interrupted = threading.Event()
    closed = threading.Event()
    pragmas = []

    class SlowCheckpoint(sqlite3.Connection):
        def execute(self, sql, *args):
            if sql == "PRAGMA wal_checkpoint(PASSIVE)":
                pragmas.extend(
                    self.execute(f"PRAGMA {name}").fetchone()[0]
                    for name in ("synchronous", "wal_autocheckpoint", "busy_timeout")
                )
                loop.call_soon_threadsafe(started.set)
                if not interrupted.wait(5):
                    raise sqlite3.OperationalError("checkpoint was not interrupted")
            return super().execute(sql, *args)

        def interrupt(self):
            super().interrupt()
            interrupted.set()

        def close(self):
            try:
                with (
                    pytest.raises(LocalProtocolError, match="lease"),
                    closing(open_store(tmp_path)),
                ):
                    pass
            finally:
                super().close()
            closed.set()

    connect = sqlite3.connect

    def connect_checkpoint(*args, **kwargs):
        if kwargs.get("check_same_thread") is False:
            kwargs["factory"] = SlowCheckpoint
        return connect(*args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", connect_checkpoint)
    with closing(open_store(tmp_path)) as store:
        if interrupt_start:
            start = threading.Thread.start

            def interrupted_start(thread):
                start(thread)
                # SIGINT can interrupt start() after it launches the native thread.
                raise KeyboardInterrupt

            with monkeypatch.context() as startup:
                startup.setattr(threading.Thread, "start", interrupted_start)
                with pytest.raises(KeyboardInterrupt):
                    write_input(store, 5 * 1024 * 1024)
        else:
            write_input(store, 5 * 1024 * 1024)
        async with asyncio.timeout(5):
            await started.wait()
        thread = store._checkpointer._thread
        assert thread is not None and thread.daemon and thread.is_alive()
        assert pragmas == [2, 0, 100]
        for index in range(3):
            with store.transaction():
                store.set_cursor(f"s{index}")
            assert store._checkpointer._thread is thread
        await asyncio.sleep(
            0.11
        )  # A timer on the loop runs while checkpoint I/O is held.
        assert not closed.is_set()
    assert interrupted.is_set() and closed.is_set()
    assert not thread.is_alive()
    (checkpoint,) = [
        record
        for record in caplog.records
        if record.getMessage().startswith("Durable WAL checkpoint:")
    ]
    assert checkpoint.levelname == "WARNING"
    assert checkpoint.args[-1] >= 100
    with closing(open_store(tmp_path)) as reopened:
        assert reopened.cursor == "s2"


def test_forked_store_close_drops_checkpoint_references_without_touching_them(tmp_path):
    with closing(open_store(tmp_path)) as store:
        # Model a fork from a process with a live, possibly locked worker.
        checkpointer = store._checkpointer
        checkpointer._pid = -1
        checkpointer._enabled = True
        checkpointer._thread = checkpointer._conn = checkpointer._lock = object()
        checkpointer.schedule(True)
        store.close()
        assert checkpointer._thread is None
        assert checkpointer._conn is None
    open_store(tmp_path).close()
