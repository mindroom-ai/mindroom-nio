"""Exercise the durable runner against real HTTP and SQLite boundaries."""

import asyncio
import json
from contextlib import asynccontextmanager, nullcontext
from dataclasses import replace
from uuid import uuid4

import pytest
from aiohttp import web

from nio import Api, TimelineEventProvenance, ToDeviceMessage
from nio.crypto import OlmAccount, OlmDevice
from nio.durable import DurableSyncConfig
from nio.durable.codec import restore_event
from nio.durable.model import RecordKind, SyncRecord
from nio.durable.transport import HttpError
from nio.exceptions import LocalProtocolError

from .client_test import (
    ROOM,
    USER,
    capture_unprepared,
    client,
    open_session,
    response,
)
from .crypto_test import publish_account, room_key_request
from .store_test import durable_ack, fail_commit, message, trace


async def empty_json_response(_):
    return web.json_response({})


@asynccontextmanager
async def homeserver(sync, *, query=None, claim=None, membership=None, invites=None):
    requests = []

    async def handle(request):
        requests.append((request.path, dict(request.query)))
        assert request.headers["Authorization"] == "Bearer test-token"
        assert "access_token" not in request.query
        if request.path.endswith("/sync"):
            return await sync(request)
        if request.path.endswith("/keys/upload"):
            return web.json_response({"one_time_key_counts": {"signed_curve25519": 50}})
        if request.path.endswith("/keys/query"):
            if query is not None:
                return await query(request)
            return web.json_response({"device_keys": {USER: {}}})
        if request.path.endswith("/keys/claim") and claim is not None:
            return await claim(request)
        if (
            request.path.endswith("/members")
            and request.query.get("membership") == "invite"
        ):
            return (
                await invites(request)
                if invites is not None
                else web.json_response({"chunk": []})
            )
        if membership is not None:
            return await membership(request)
        raise AssertionError(request.path)

    application = web.Application()
    application.router.add_route("*", "/{path:.*}", handle)
    runner = web.AppRunner(application)
    await runner.setup()
    server = web.TCPSite(runner, "127.0.0.1", 0)
    await server.start()
    try:
        port = server._server.sockets[0].getsockname()[1]
        yield f"http://127.0.0.1:{port}", requests
    finally:
        await runner.cleanup()


async def drain_sync(session):
    records = []
    async with asyncio.timeout(5):
        while True:
            await session.wait_for_work()
            batch = await session.next_batch()
            records.extend(batch.records)
            await session.ack(batch)
            if batch.completes_sync:
                return records


def held_polls(*names):
    """Hold each sync request until the test answers it; check its query values."""
    polls = asyncio.Queue()
    answers = []

    async def sync(request):
        answer = asyncio.get_running_loop().create_future()
        answers.append(answer)
        await polls.put((tuple(request.query.get(name) for name in names), answer))
        return await answer

    async def next_poll(*expected):
        async with asyncio.timeout(5):
            requested, answer = await polls.get()
        assert requested == expected
        return answer

    return sync, next_poll, answers


@pytest.mark.asyncio
async def test_partial_key_query_defers_missing_users_without_blocking_completion(
    tmp_path,
):
    queries = 0
    stop = asyncio.Event()

    async def query(request):
        nonlocal queries
        queries += 1
        if queries > 2:
            return web.Response(status=400)
        return web.json_response({"device_keys": {}, "failures": {"example.org": {}}})

    async def sync(request):
        if request.query.get("since"):
            await stop.wait()
        return web.Response(body=response())

    async with homeserver(sync, query=query) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        nio_client.olm.users_for_key_query.add(USER)
        task = asyncio.create_task(session.run())
        try:
            await drain_sync(session)
            await session.quiesce()
            await task
            assert queries == 1
            assert nio_client.olm.users_for_key_query == {USER}
        finally:
            stop.set()
            await session.close()
            await nio_client.close()
    reopened = open_session(tmp_path)
    try:
        assert reopened.client.olm.users_for_key_query == {USER}
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_runner_completes_after_claim_observation_without_requerying(tmp_path):
    remote_user = "@bob:remote.example.org"
    peer = OlmAccount()
    peer.generate_one_time_keys(1)
    key_id, public_key = next(iter(peer.one_time_keys["curve25519"].items()))
    device = OlmDevice(USER, "OTHER", peer.identity_keys)
    signed_key = {"key": public_key}
    signed_key["signatures"] = {
        USER: {"ed25519:OTHER": peer.sign(Api.to_canonical_json(signed_key))}
    }

    session = open_session(tmp_path)
    try:
        async with session._crypto_lock:
            await session._accept_response(b'{"next_batch":"s1"}')
        olm = session.client.olm
        with session._store.transaction():
            publish_account(olm)
            olm.device_store.add(device)
            olm.store.save_device_keys({USER: {device.id: device}})
            olm.verify_device(device)
            key_request, _ = room_key_request(olm)
            olm.handle_to_device_event(key_request)
            assert olm.collect_key_requests() == []  # Waiting for an Olm session.
            olm.unverify_device(device)  # The claim will surface the untrusted request.
            olm.users_for_key_query.update({USER, remote_user})
            session._crypto.capture()
    finally:
        await session.close()

    async def query(request):
        users = (await request.json())["device_keys"]
        if users == {remote_user: []}:
            return web.Response(status=400)  # A duplicate would withhold completion.
        assert users == {USER: [], remote_user: []}
        return web.json_response(
            {"device_keys": {USER: {}}, "failures": {"remote.example.org": {}}}
        )

    async def claim(request):
        assert (await request.json())["one_time_keys"] == {
            USER: {device.id: "signed_curve25519"}
        }
        return web.json_response(
            {
                "one_time_keys": {
                    USER: {device.id: {f"signed_curve25519:{key_id}": signed_key}}
                }
            }
        )

    async def sync(request):
        raise AssertionError("quiesced runner must only drain prepared input")

    async with homeserver(sync, query=query, claim=claim) as (url, requests):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        try:
            await session.quiesce()
            async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
                tasks.create_task(session.run())
                await session.wait_for_work()
                observation = await session.next_batch()
                assert not observation.completes_sync
                (record,) = observation.records
                assert record.kind is RecordKind.TO_DEVICE
                assert restore_event(record).request_id == key_request.request_id
                await session.ack(observation)
                await session.wait_for_work()
                completion = await session.next_batch()
                assert completion.completes_sync and not completion.records
                assert completion.sequence == observation.sequence + 1
                await session.ack(completion)
            assert [path.split("/keys/")[-1] for path, _ in requests] == [
                "query",
                "claim",
            ]
            assert nio_client.olm.users_for_key_query == {remote_user}
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_runner_commits_before_advancing_cursor_and_finishes_empty_sync(tmp_path):
    second_poll = asyncio.Event()
    release = asyncio.Event()

    async def sync(request):
        if request.query.get("since") == "s1":
            second_poll.set()
            await release.wait()
            return web.json_response({"next_batch": "s2"})
        return web.Response(body=response())

    async with homeserver(sync) as (url, requests):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        task = asyncio.create_task(session.run())
        try:
            records = await drain_sync(session)
            assert [
                restore_event(x).body for x in records if x.kind is RecordKind.TIMELINE
            ] == ["hello 0"]
            async with asyncio.timeout(5):
                await second_poll.wait()
            assert session.cursor == "s1"
            assert session._store.input is None
            release.set()
            assert await drain_sync(session) == []
            await session.quiesce()
            await task
            assert session.cursor == "s2"
            assert any(path.endswith("/keys/upload") for path, _ in requests)
        finally:
            release.set()
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_each_classic_run_polls_with_timeout_zero_until_it_accepts_a_response(
    tmp_path,
):
    sync, next_poll, answers = held_polls("timeout")
    async with homeserver(sync) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        runner = asyncio.create_task(session.run())
        try:
            await next_poll("0")
            request = session._transport.request

            async def discard_once(*args, **kwargs):
                session._transport.request = request
                body = await request(*args, **kwargs)
                # Local work takes the source after this poll completed.
                session._poll = None
                return body

            session._transport.request = discard_once
            # Local work takes the source before the first response arrives.
            session._poll.cancel()
            # Answer the poll discard_once discards, then the one the run accepts.
            for _ in range(2):
                (await next_poll("0")).set_result(web.Response(body=response()))
            await drain_sync(session)
            (await next_poll("30000")).set_result(
                web.json_response({"errcode": "M_FORBIDDEN"}, status=403)
            )
            with pytest.raises(HttpError):
                await runner
            runner = asyncio.create_task(session.run())
            (await next_poll("0")).set_result(web.json_response({"next_batch": "s1"}))
            assert await drain_sync(session) == []
            await next_poll("30000")
            await session.quiesce()
            await runner
        finally:
            for answer in answers:
                if not answer.done():
                    answer.set_result(web.json_response({"next_batch": "s1"}))
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_runner_drains_retained_output_before_another_poll(tmp_path):
    session = open_session(tmp_path)
    await session._accept_response(response())
    first = await session.next_batch()
    await session.close()
    polled = asyncio.Event()

    async def sync(request):
        polled.set()
        return web.json_response({"next_batch": "s2"})

    async with homeserver(sync) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        reopened = open_session(tmp_path, nio_client)
        task = asyncio.create_task(reopened.run())
        try:
            assert await reopened.next_batch() == first
            assert not polled.is_set()
            records = await drain_sync(reopened)
            assert any(x.kind is RecordKind.TIMELINE for x in records)
            await reopened.quiesce()
            await task
        finally:
            await reopened.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_rejoin_discards_old_members_and_does_not_mark_initial_tail_live(
    tmp_path,
):
    first = json.loads(response())
    old_member = dict(first["rooms"]["join"][ROOM]["state"]["events"][0])
    old_member.update(state_key="@old:example.org", event_id="$old")
    first["rooms"]["join"][ROOM]["state"]["events"].append(old_member)
    departure = json.loads(response(token="s2", messages=0))
    info = departure["rooms"].pop("join")
    info[ROOM]["state"]["events"][0]["content"]["membership"] = "leave"
    departure["rooms"]["leave"] = info
    responses = [first, departure, json.loads(response(token="s3"))]
    completed = asyncio.Event()

    async def sync(request):
        if responses:
            return web.json_response(responses.pop(0))
        await completed.wait()
        return web.json_response({"next_batch": "s4"})

    async with homeserver(sync) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        task = asyncio.create_task(session.run())
        try:
            joined = await drain_sync(session)
            left = await drain_sync(session)
            records = await drain_sync(session)
            assert [
                record.membership.current_epoch
                for group in (joined, left, records)
                for record in group
                if record.membership is not None
            ] == [0, 1, 1]
            assert {x.provenance for x in records if x.kind is RecordKind.TIMELINE} == {
                TimelineEventProvenance.HISTORY
            }
            await session.quiesce()
            await task
        finally:
            completed.set()
            await session.close()
            await nio_client.close()
    reopened = open_session(tmp_path)
    try:
        assert set(reopened.client.rooms[ROOM].users) == {USER}
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_quiesce_waits_for_completion_acknowledgement(tmp_path):
    async def sync(request):
        raise AssertionError("quiesce must not start another source request")

    async with homeserver(sync) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        await session._accept_response(response())
        runner = asyncio.create_task(session.run())
        stopping = asyncio.create_task(session.quiesce())
        try:
            async with asyncio.timeout(5):
                while True:
                    await session.wait_for_work()
                    batch = await session.next_batch()
                    if batch.completes_sync:
                        break
                    await session.ack(batch)
            assert not runner.done()
            await session.ack(batch)
            await stopping
            await runner
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [False, True])
async def test_sync_preparation_retains_a_due_crypto_request_unless_the_lock_is_held(
    tmp_path, held
):
    session = open_session(tmp_path)
    try:
        # A new device's key upload is due after this otherwise empty sync.
        async with session._crypto_lock if held else nullcontext():
            await session._accept_response(b'{"next_batch":"s1"}')
        pending = session._crypto._pending()
        assert (pending[0].kind if pending else None) == (None if held else "upload")
        # The sync stays incomplete until the runner's maintenance pass.
        assert session._store.has_input()
        assert await session.next_batch() is None
        assert session.cursor == "s1"
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_runner_completes_empty_input_left_unprepared_by_an_earlier_release(
    tmp_path,
):
    polled = asyncio.Event()
    stop = asyncio.Event()

    async def sync(request):
        since = request.query.get("since")
        if since == "s2":
            polled.set()
        if since is not None:
            await stop.wait()
        return web.Response(body=response())

    async with homeserver(sync) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        runner = asyncio.create_task(session.run())
        await drain_sync(session)
        await session.quiesce()
        await runner
        capture_unprepared(session, b'{"next_batch":"s2"}')
        await session.close()
        await nio_client.close()
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        runner = asyncio.create_task(session.run())
        try:
            assert await drain_sync(session) == []
            async with asyncio.timeout(5):
                await polled.wait()
            assert session.cursor == "s2"
            assert not runner.done()
        finally:
            stop.set()
            await session.close()
            await nio_client.close()
            await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
async def test_only_final_batch_ack_commits_completion(tmp_path):
    session = open_session(tmp_path, config=DurableSyncConfig(max_batch_records=1))
    try:
        session.client.olm.account.shared = True
        await session._accept_response(response(messages=3))
        store = session._store
        statements = trace(store)
        first = await session.next_batch()
        with pytest.raises(LocalProtocolError, match="another durable stream"):
            await session.ack(replace(first, stream_id=uuid4()))
        with pytest.raises(LocalProtocolError, match="oldest"):
            await session.ack(replace(first, sequence=first.sequence + 1))
        assert "COMMIT" not in statements
        while batch := await session.next_batch():
            statements.clear()
            await session.ack(batch)
            await session.ack(batch)  # A duplicate neither writes nor completes again.
            assert statements.count("COMMIT") == 1
            following = await session.next_batch()
            assert following.sequence == batch.sequence + 1
            assert (
                any(sql.startswith("DELETE FROM NioDurableInput") for sql in statements)
                == following.completes_sync
            )
            if following.completes_sync:
                assert not store.has_input()
                assert not following.records
                statements.clear()
                await session.ack(following)
                assert "COMMIT" not in statements
                assert durable_ack(store) == (batch.sequence, 1)
                assert await session.next_batch() is None
                break
            assert store.continuation["phase"] == "prepared"
        else:
            pytest.fail("last record batch did not publish completion")
    finally:
        await session.close()


def prepared_batch(session):
    session.client.olm.account.shared = True
    with session._store.transaction():
        session._store.capture(b"{}")
        session._store.save_continuation({"phase": "prepared"})
        return session._store.publish((message(),))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "guard", ["pending", "query", "outgoing", "maintenance", "lock"]
)
async def test_ack_leaves_prepared_input_when_crypto_needs_the_runner(tmp_path, guard):
    session = open_session(tmp_path)
    try:
        store = session._store
        batch = prepared_batch(session)
        if guard == "pending":
            with store.transaction():
                session._crypto.enqueue_query({USER})
        elif guard == "query":
            session.client.olm.users_for_key_query.add(USER)
        elif guard == "outgoing":
            session.client.outgoing_to_device_messages.append(
                ToDeviceMessage("m.dummy", USER, "ALICE", {})
            )
        elif guard == "maintenance":
            session._outbound.maintenance_due = True
        pending = session._crypto._pending()
        outgoing = session.client.outgoing_to_device_messages.copy()
        statements = trace(store)
        async with session._crypto_lock if guard == "lock" else nullcontext():
            await session.ack(batch)
        assert statements.count("COMMIT") == 1
        assert durable_ack(store) == (batch.sequence, 0)
        assert await session.next_batch() is None
        assert store.continuation["phase"] == "prepared"
        assert session._crypto._pending() == pending
        assert session.client.outgoing_to_device_messages == outgoing
        assert session._crypto._messages == []
        assert session.client.olm.users_for_key_query == (
            {USER} if guard == "query" else set()
        )
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_failed_ack_completion_replays_after_poisoning(tmp_path, monkeypatch):
    session = open_session(tmp_path)
    try:
        batch = prepared_batch(session)

        with monkeypatch.context() as failure:
            fail_commit(failure, session._store, RuntimeError("ack commit failed"))
            with pytest.raises(RuntimeError, match="ack commit failed"):
                await session.ack(batch)
        assert session.poisoned
    finally:
        await session.close()
    reopened = open_session(tmp_path)
    try:
        assert await reopened.next_batch() == batch
        assert reopened._store.continuation["phase"] == "prepared"
        reopened.client.olm.account.shared = True
        await reopened.ack(batch)
        assert (await reopened.next_batch()).completes_sync
        assert not reopened._store.has_input()
    finally:
        await reopened.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("ack_before_handoff", [False, True])
async def test_runner_rechecks_completion_after_crypto_lock_handoff(
    tmp_path, ack_before_handoff
):
    session = open_session(tmp_path)
    waiting = asyncio.Event()
    maintained = asyncio.Event()
    maintain = session._maintain_crypto

    async def observe_handoff():
        waiting.set()
        await maintain()
        maintained.set()

    session._maintain_crypto = observe_handoff
    session._quiescing = True
    try:
        async with asyncio.timeout(5):
            async with session._crypto_lock:
                session.client.olm.account.shared = True
                await session._accept_response(b'{"next_batch":"s1"}')
                runner = asyncio.create_task(session.run())
                await waiting.wait()
                # A crypto response can publish observations while the runner
                # waits for the lock with otherwise drained input.
                with session._store.transaction(phase="crypto"):
                    observation = session._store.publish(
                        (SyncRecord(RecordKind.TO_DEVICE, None, {"type": "m.dummy"}),)
                    )
            if ack_before_handoff:
                # Ack runs synchronously before the woken waiter acquires the lock.
                await session.ack(observation)
                assert not session._store.has_input()
            await maintained.wait()
            if not ack_before_handoff:
                assert not session._store.has_input()
                assert await session.next_batch() == observation
                await session.ack(observation)
            completion = await session.next_batch()
            assert completion.completes_sync
            assert completion.sequence == observation.sequence + 1
            await session.ack(completion)
            assert await session.next_batch() is None
            await runner
    finally:
        await session.close()
