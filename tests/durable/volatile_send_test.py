"""Short-lived replies commit only their Olm ratchet before sending."""

import asyncio
import json
from contextlib import asynccontextmanager
from functools import partial
from types import SimpleNamespace

import pytest
from aiohttp import ClientSession, web

from nio import KeysQueryResponse, LocalProtocolError, ToDeviceEvent, ToDeviceResponse
from nio.durable import transport

from .client_test import USER
from .pinned_transport_test import (
    PEER,
    notice,
    peer,
    query_body,
    saved_session,
    seed_session,
    transport_client,
)
from .runner_test import homeserver
from .store_test import fail_commit, held_commit, publish


@pytest.fixture
def replies(tmp_path, peer):
    peer_olm, keys = peer

    @asynccontextmanager
    async def connect(url="https://example.org", *, seed=True):
        async with transport_client(tmp_path, url, True) as (client, owner):
            if seed:
                await seed_session(client, owner, keys)

            send = partial(
                client.encrypted_to_device,
                recipient_ed25519=peer_olm.account.identity_keys["ed25519"],
                volatile=True,
            )

            yield client, owner, send

    return connect


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [1, 4])
async def test_volatile_overlaps_http_without_a_query(
    replies, peer, monkeypatch, count
):
    max_in_flight = in_flight = calls = 0

    async def http(method, path, body, *, before_attempt=None):
        nonlocal max_in_flight, in_flight, calls
        if before_attempt:
            before_attempt()
        calls += 1
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        await asyncio.sleep(0.16)
        in_flight -= 1
        return json.dumps(query_body(peer[1]) if "/keys/query" in path else {}).encode()

    async with replies() as (_, owner, reply):
        monkeypatch.setattr(owner._transport, "request", http)
        clock = asyncio.get_running_loop().time
        start = clock()
        await asyncio.gather(*(reply(notice(i), volatile=False) for i in range(count)))
        durable_elapsed = clock() - start
        assert (calls, max_in_flight) == (2 * count, 1)
        calls = max_in_flight = 0
        start = clock()
        await asyncio.gather(*(reply(notice(i)) for i in range(count)))
        assert clock() - start < durable_elapsed
        assert (calls, max_in_flight) == (count, count)


@pytest.mark.asyncio
async def test_volatile_bypasses_pending_http_and_survives_restart(
    replies, peer, monkeypatch
):
    seen = []
    ready, release = asyncio.Event(), asyncio.Event()
    peer_olm, _ = peer

    async def http(method, path, body, *, before_attempt):
        before_attempt()
        assert method == "PUT" and "/sendToDevice/" in path
        seen.append((path, json.loads(body)["messages"][PEER]["OTHER"]))
        if len(seen) == 24:
            ready.set()
        await release.wait()
        return b"{}"

    def decrypt(content):
        event = ToDeviceEvent.parse_event(
            {"sender": USER, "type": "m.room.encrypted", "content": content}
        )
        return peer_olm.decrypt_event(event).source["content"]["value"]

    async with replies() as (client, owner, reply):
        monkeypatch.setattr(owner._transport, "request", http)
        with owner._store.transaction():
            retained = owner._crypto.enqueue_query({USER})
        curve25519 = client.olm.device_store[PEER]["OTHER"].curve25519
        async with owner._crypto_lock, asyncio.timeout(5), asyncio.TaskGroup() as tasks:
            batch = [tasks.create_task(reply(notice(i))) for i in range(24)]
            await ready.wait()
            waiter = tasks.create_task(reply(notice(24)))
            await asyncio.sleep(0)
            semaphore, count = owner._outbound._volatile_semaphores[curve25519]
            assert semaphore.locked() and count == 25 and len(seen) == 24
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
            release.set()
        assert all(isinstance(task.result(), ToDeviceResponse) for task in batch)
        assert {decrypt(content) for _, content in reversed(seen)} == set(range(24))
        ratchet = saved_session(owner)
        assert not owner._outbound._volatile_semaphores
        assert owner._crypto._pending()[0] == retained
    async with replies(seed=False) as (_, owner, reply):
        assert saved_session(owner) == ratchet
        assert owner._crypto._pending()[0] == retained
        monkeypatch.setattr(owner._transport, "request", http)
        await reply(notice(25))
        assert decrypt(seen[-1][1]) == 25
        assert len({path for path, _ in seen}) == len(seen) == 25


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason",
    [
        "unknown",
        "no_session",
        "dirty",
        "query",
        "late_query",
        "wedged",
        "to_device",
        "wildcard",
    ],
)
async def test_volatile_fallback(replies, peer, monkeypatch, reason):
    sent = []
    _, keys = peer

    async def http(method, path, body, **kwargs):
        assert not kwargs
        sent.append(path)
        if "/keys/query" in path:
            return json.dumps(query_body(keys)).encode()
        if "/keys/claim" in path:
            key = dict([next(iter(keys["one_time_keys"].items()))])
            return json.dumps({"one_time_keys": {PEER: {"OTHER": key}}}).encode()
        return b"{}"

    async with replies(seed=reason not in {"unknown", "no_session"}) as (
        client,
        owner,
        reply,
    ):
        olm, crypto = client.olm, owner._crypto
        with owner._store.transaction():
            if reason == "no_session":
                client._handle_olm_response(
                    KeysQueryResponse.from_dict(query_body(keys))
                )
            elif reason in {"dirty", "query"}:
                olm.users_for_key_query.add(PEER)
                if reason == "query":
                    crypto.enqueue_query()
                    assert PEER not in olm.users_for_key_query
            elif reason == "wedged":
                olm.wedged_devices.append(olm.device_store[PEER]["OTHER"])
            elif reason in {"to_device", "wildcard"}:
                crypto.enqueue_to_device(
                    "org.example.notice",
                    {
                        "messages": {
                            PEER: {"*" if reason == "wildcard" else "OTHER": {}}
                        }
                    },
                )
        if reason == "late_query":
            original = owner._outbound.async_transaction

            def transaction():
                monkeypatch.setattr(owner._outbound, "async_transaction", original)
                with owner._store.transaction():
                    crypto.enqueue_query({PEER})
                return original()

            monkeypatch.setattr(owner._outbound, "async_transaction", transaction)
        monkeypatch.setattr(owner._transport, "request", http)
        assert isinstance(await reply(notice()), ToDeviceResponse)
        assert any("/keys/query" in path for path in sent)
        assert "/sendToDevice/m.room.encrypted/" in sent[-1]
        assert owner._crypto._pending() is None
        assert not owner._outbound._volatile_semaphores


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason",
    ["tx_id", "pin", "deleted", "blacklisted", "late_deleted", "encrypt", "commit"],
)
async def test_volatile_refusals_and_crypto_failures(replies, monkeypatch, reason):
    async with replies() as (client, owner, reply):
        device = client.olm.device_store[PEER]["OTHER"]
        kwargs = {}
        expected = LocalProtocolError
        if reason == "tx_id":
            kwargs["tx_id"] = "explicit"
        elif reason == "pin":
            device.ed25519 = "different"
        elif reason == "deleted":
            device.deleted = True
        elif reason == "blacklisted":
            client.blacklist_device(device)
        elif reason == "late_deleted":
            original = owner._outbound.async_transaction

            def transaction():
                device.deleted = True
                return original()

            monkeypatch.setattr(owner._outbound, "async_transaction", transaction)
        else:
            expected = RuntimeError
            if reason == "commit":
                fail_commit(monkeypatch, owner._store, RuntimeError("commit failed"))
            else:

                def fail(*args):
                    raise RuntimeError("encryption failed")

                monkeypatch.setattr(client.olm, "_olm_encrypt", fail)
        with pytest.raises(expected):
            await reply(notice(), **kwargs)
        assert owner.poisoned == (expected is RuntimeError)
        assert not owner._outbound._volatile_semaphores
        assert client.client_session is None


@pytest.mark.asyncio
@pytest.mark.parametrize("close", [None, "owner", "client"])
async def test_volatile_socket_retry_respects_close(replies, close):
    sent = []

    async def send(request):
        sent.append((request.path, await request.text()))
        if len(sent) == 1:
            if close == "client":
                await client.close()
            else:
                if close == "owner":
                    await owner.close()
                    assert not client.client_session.closed
                request.transport.close()
        return web.json_response({})

    async with homeserver(None, membership=send) as (url, _):
        async with replies(url) as (client, owner, reply), asyncio.timeout(5):
            if close is not None:
                reason = "durable sync session" if close == "owner" else "closed"
                with pytest.raises(LocalProtocolError, match=reason):
                    await reply(notice())
                assert len(sent) == 1
                if close == "client":
                    assert client.client_session is None
            else:
                assert isinstance(await reply(notice()), ToDeviceResponse)
                assert len(sent) == 2 and sent[0] == sent[1]
            assert not owner.poisoned
            assert not owner._outbound._volatile_semaphores


@pytest.mark.asyncio
async def test_volatile_does_not_mask_http_assertion_with_open_session(
    replies, monkeypatch
):
    failure = AssertionError("unrelated HTTP failure")

    async def request(session, *args, **kwargs):
        assert not session.closed
        raise failure

    monkeypatch.setattr(ClientSession, "request", request)
    async with replies() as (_, owner, reply):
        with pytest.raises(AssertionError) as caught:
            await reply(notice())
        assert caught.value is failure
        assert not owner.poisoned
        assert not owner._outbound._volatile_semaphores


@pytest.mark.asyncio
async def test_volatile_rechecks_recipient_after_intervening_commit(
    replies, monkeypatch
):
    async def send(request):
        return web.json_response({})

    async with homeserver(None, membership=send) as (url, requests):
        async with replies(url) as (client, owner, reply), asyncio.timeout(5):
            make_durable = client._make_durable

            async def wait_for_commit():
                # Start an unrelated commit between Transport's check and HTTP.
                started, release, _ = held_commit(monkeypatch, owner._store)
                writing = asyncio.create_task(publish(owner._store))

                def invalidate_recipient():
                    client.olm.device_store[PEER]["OTHER"].deleted = True
                    release.set()

                try:
                    assert await asyncio.to_thread(started.wait, 5)
                    asyncio.get_running_loop().call_soon(invalidate_recipient)
                    await make_durable()
                finally:
                    release.set()
                    await writing

            monkeypatch.setattr(client, "_make_durable", wait_for_commit)
            with pytest.raises(LocalProtocolError, match="unavailable or blocked"):
                await reply(notice())
            assert not requests
            assert not owner.poisoned
            assert not owner._outbound._volatile_semaphores


@pytest.mark.asyncio
async def test_volatile_refuses_http_session_without_attempt_guard(replies):
    async def send(request):
        return web.json_response({})

    async with homeserver(None, membership=send) as (url, requests):
        async with replies(url) as (client, owner, reply):
            client.client_session = ClientSession()
            with pytest.raises(LocalProtocolError, match="guarded requests"):
                await reply(notice())
            assert not requests
            assert not owner.poisoned


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "action",
    ["retry", "cancel", "close", "close_owner", "delete", "http_error", "invalid"],
)
async def test_volatile_http_lifecycle(replies, monkeypatch, action):
    baseline = asyncio.all_tasks()
    sent = []
    backoff, resume = asyncio.Event(), asyncio.Event()

    async def sleep(_delay):
        backoff.set()
        await resume.wait()

    async def send(request):
        sent.append((request.path, await request.text()))
        if len(sent) != 1:
            return web.json_response({})
        if action == "http_error":
            return web.Response(status=403)
        if action == "invalid":
            return web.json_response({"errcode": "M_FORBIDDEN"})
        return web.Response(status=429)

    monkeypatch.setattr(transport, "asyncio", SimpleNamespace(sleep=sleep))
    async with homeserver(None, membership=send) as (url, _):
        async with replies(url) as (client, owner, reply), asyncio.timeout(5):
            if action in {"http_error", "invalid"}:
                with pytest.raises(LocalProtocolError):
                    await reply(notice())
            else:
                task = asyncio.create_task(reply(notice()))
                try:
                    await backoff.wait()
                    if action == "cancel":
                        task.cancel()
                    elif action == "close":
                        await client.close()
                    elif action == "close_owner":
                        await owner.close()
                    elif action == "delete":
                        client.olm.device_store[PEER]["OTHER"].deleted = True
                    resume.set()
                    if action == "retry":
                        await task
                        assert len(sent) == 2 and sent[0] == sent[1]
                    else:
                        expected = (
                            asyncio.CancelledError
                            if action == "cancel"
                            else LocalProtocolError
                        )
                        with pytest.raises(expected):
                            await task
                        assert len(sent) == 1
                        if action == "close":
                            assert client.client_session is None
                finally:
                    if not task.done():
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
            assert not owner.poisoned
            assert not owner._outbound._volatile_semaphores
        async with replies(url, seed=False) as (_, owner, _):
            assert owner._crypto._pending() is None
    assert asyncio.all_tasks() <= baseline
