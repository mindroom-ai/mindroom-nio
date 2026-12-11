"""WAL settings, size bounds, and off-loop checkpoint lifecycle."""

import asyncio
import os
import sqlite3
import threading
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from nio.crypto import InboundGroupSession, Olm, OlmAccount, OutboundGroupSession
from nio.durable._wal import (
    WAL_CHECKPOINT_THRESHOLD_BYTES,
    WalCheckpointer,
    sqlite_supports_offloop_checkpoint,
)
from nio.exceptions import LocalProtocolError

from .client_test import ROOM, open_session
from .store_test import open_store

requires_offloop_checkpoint = pytest.mark.skipif(
    not sqlite_supports_offloop_checkpoint(sqlite3.sqlite_version_info),
    reason="off-loop checkpoints require the SQLite WAL-reset fix",
)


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


def test_standalone_checkpoint_scheduling_ignores_rolled_back_writes(
    tmp_path, monkeypatch
):
    with closing(open_store(tmp_path)) as store:
        store.matrix.save_account(OlmAccount())
        calls = []
        monkeypatch.setattr(store._checkpointer, "schedule", calls.append)
        with pytest.raises(RuntimeError, match="abort"), store.database.atomic():
            store.matrix.save_sync_token("rolled-back")
            raise RuntimeError("abort")
        assert calls == []

        with store.database.atomic():
            assert store.matrix.load_sync_token() is None
        store.matrix.save_sync_token("s1")
        with store.database.atomic():
            assert store.matrix.load_sync_token() == "s1"
        assert calls == [False, True, False]


def test_standalone_post_commit_failure_does_not_invalidate_write(
    tmp_path, monkeypatch, caplog
):
    def fail(wrote):
        assert wrote
        raise RuntimeError("maintenance failed")

    with closing(open_store(tmp_path)) as store:
        store.matrix.save_account(OlmAccount())
        monkeypatch.setattr(store.database, "_after_commit", fail)
        store.matrix.save_sync_token("s1")
        assert caplog.messages == ["Durable SQLite post-commit bookkeeping failed"]
    with closing(open_store(tmp_path)) as reopened:
        assert reopened.matrix.load_sync_token() == "s1"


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


@pytest.mark.parametrize("fast_growth", [False, True])
def test_complete_checkpoint_with_unreset_wal_cools_down(
    tmp_path, monkeypatch, fast_growth
):
    path = tmp_path / "durable.db"
    wal = path.with_suffix(".db-wal")
    threshold = WAL_CHECKPOINT_THRESHOLD_BYTES
    size = threshold + 4096
    with wal.open("wb") as file, closing(WalCheckpointer(path, enabled=True)) as cp:
        file.truncate(size)
        # Simulate a complete PASSIVE whose snapshot missed later writes.
        monkeypatch.setattr(cp, "_run", lambda: None)
        cp.schedule(True)
        first = cp._thread
        assert first is not None
        first.join(5)
        assert not first.is_alive()

        for _ in range(1 if fast_growth else 63):
            cp.schedule(True)
            assert cp._thread is None
        if fast_growth:
            file.truncate(size + threshold)
        cp.schedule(True)
        assert cp._thread not in (None, first)


async def wait_for_checkpoint(thread):
    async with asyncio.timeout(5):
        while thread.is_alive():
            await asyncio.sleep(0.001)


@requires_offloop_checkpoint
@pytest.mark.asyncio
async def test_large_writes_after_idle_checkpoint_do_not_checkpoint_on_writer(tmp_path):
    with closing(open_store(tmp_path)) as store:
        wal = Path(f"{store.path}-wal")
        checkpointer = store._checkpointer
        writer_checkpoints = []

        def track_writer_pragma(action, arg, value, _database, _trigger):
            if action == sqlite3.SQLITE_PRAGMA and arg.lower() == "wal_checkpoint":
                writer_checkpoints.append(value)
            return sqlite3.SQLITE_OK

        def wal_generation():
            # Bytes 12–15 of the WAL header hold SQLite's checkpoint sequence.
            with wal.open("rb") as file:
                file.seek(12)
                return int.from_bytes(file.read(4), "big")

        store.database.connection().set_authorizer(track_writer_pragma)
        write_input(store, 10 * 1024 * 1024)
        assert wal.stat().st_size > 8 * 1024 * 1024
        first = checkpointer._thread
        assert first is not None
        await wait_for_checkpoint(first)
        await asyncio.sleep(0.01)  # Leave the writer idle with a finished worker.
        generation = wal_generation()
        assert checkpointer._thread is first  # Idle, but not yet reaped by a writer.

        write_input(store, 16 * 1024 * 1024)
        assert wal.stat().st_size > 8 * 1024 * 1024
        assert wal_generation() == generation + 1
        assert not writer_checkpoints
        second = checkpointer._thread
        assert second is not None and second is not first
        await wait_for_checkpoint(second)
        assert not checkpointer._last_incomplete


@requires_offloop_checkpoint
def test_giant_commit_checkpoints_off_loop_first(tmp_path):
    with closing(open_store(tmp_path)) as store:
        writer_sql = []
        store.database.connection().set_trace_callback(writer_sql.append)
        write_input(store, 12 * 1024 * 1024)
        assert Path(f"{store.path}-wal").stat().st_size > 8 * 1024 * 1024
        assert store._checkpointer._thread is not None
        assert "PRAGMA wal_checkpoint(PASSIVE)" not in writer_sql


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

            writer_sql = []
            store.database.connection().set_trace_callback(writer_sql.append)
            assert Path(f"{store.path}-wal").stat().st_size > 8 * 1024 * 1024
            assert_checkpoint_backoff(store)
            assert "PRAGMA wal_checkpoint(PASSIVE)" not in writer_sql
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


@requires_offloop_checkpoint
@pytest.mark.asyncio
async def test_import_keys_triggers_offloop_checkpoints_and_bounds_wal(
    tmp_path, monkeypatch
):
    identity = OlmAccount().identity_keys
    count = 2500
    keys = tmp_path / "megolm.keys"
    Olm.export_keys_static(
        (
            InboundGroupSession(
                OutboundGroupSession().session_key,
                identity["ed25519"],
                identity["curve25519"],
                ROOM,
            )
            for _ in range(count)
        ),
        str(keys),
        "passphrase",
    )
    session = open_session(tmp_path)
    try:
        store = session._store
        wal = Path(f"{store.path}-wal")
        save = session.client.store.save_inbound_group_session
        checkpointer = store._checkpointer
        run = checkpointer._run
        record = checkpointer._record_result
        start = threading.Thread.start
        launches = 0
        sizes = []
        results = []
        tail = None
        import_finished = threading.Event()

        def count_launch(thread):
            nonlocal launches, tail
            if thread.name == "nio-wal-checkpoint":
                launches += 1
                if tail is None and len(sizes) >= count // 2:
                    tail = thread
            start(thread)

        def observe_write(inbound):
            save(inbound)
            sizes.append(wal.stat().st_size)

        def run_checkpoint():
            if threading.current_thread() is tail and not import_finished.wait(15):
                return
            run()

        def record_result(row, started_at):
            if (
                row is not None
                and threading.current_thread().name == "nio-wal-checkpoint"
            ):
                results.append(row)
            record(row, started_at)

        monkeypatch.setattr(threading.Thread, "start", count_launch)
        monkeypatch.setattr(checkpointer, "_run", run_checkpoint)
        monkeypatch.setattr(checkpointer, "_record_result", record_result)
        monkeypatch.setattr(
            session.client.store, "save_inbound_group_session", observe_write
        )
        # Race real workers without joins through the first half. Delay one later
        # worker's snapshot so it covers the tail regardless of writer timing.
        try:
            await session.client.import_keys(str(keys), "passphrase")
        finally:
            import_finished.set()
        assert len(sizes) == count
        metrics = f"{launches} workers, peak WAL {max(sizes)} bytes"
        assert 1 <= launches <= 60, metrics
        assert tail is not None and checkpointer._thread is tail, metrics
        await wait_for_checkpoint(tail)
        assert any(row[2] > 0 for row in results[:-1]), metrics
        busy, frames, backfilled = results[-1]
        assert busy == 0 and 0 < backfilled == frames

        assert wal.stat().st_size > WAL_CHECKPOINT_THRESHOLD_BYTES
        with store.transaction():
            store.set_cursor("reset")
        assert wal.stat().st_size <= WAL_CHECKPOINT_THRESHOLD_BYTES
        assert sum(1 for _ in store.matrix.load_inbound_group_sessions()) == count
    finally:
        await session.close()


@requires_offloop_checkpoint
@pytest.mark.asyncio
async def test_held_wal_descriptor_survives_checkpoints_and_resets(
    tmp_path, monkeypatch
):
    with closing(open_store(tmp_path)) as store:
        wal = Path(f"{store.path}-wal")
        write_input(store, 5 * 1024 * 1024)
        held = store._wal._fd
        assert held is not None
        thread = store._checkpointer._thread
        assert thread is not None
        await wait_for_checkpoint(thread)
        with store.transaction(sync_later=True):
            store.set_cursor("reset")
        # The checkpointed WAL restarted and shrank in place: it is the same
        # file, so the held descriptor still syncs what SQLite writes.
        assert wal.stat().st_size <= WAL_CHECKPOINT_THRESHOLD_BYTES
        synced = []
        fsync = os.fsync
        monkeypatch.setattr(os, "fsync", lambda fd: synced.append(fd) or fsync(fd))
        await store.make_durable()
        assert store._wal._fd == held and synced[-1] == held
        assert os.fstat(held).st_ino == wal.stat().st_ino
        assert store._wal.synced == store._wal.commits == 1
