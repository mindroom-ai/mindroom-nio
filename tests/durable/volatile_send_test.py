"""Short-lived replies commit only their Olm ratchet before sending."""

import asyncio
import json
from contextlib import asynccontextmanager
from functools import partial
from types import SimpleNamespace

import pytest
from aiohttp import web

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
async def test_volatile_overlaps_http_without_a_query(replies, peer, monkeypatch):
    max_in_flight = in_flight = calls = 0
    arrived = asyncio.Queue()

    async def http(method, path, body, *, before_attempt=None):
        nonlocal max_in_flight, in_flight, calls
        if before_attempt:
            before_attempt()
        calls += 1
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        release = asyncio.Event()
        arrived.put_nowait(release)
        await release.wait()
        in_flight -= 1
        return json.dumps(query_body(peer[1]) if "/keys/query" in path else {}).encode()

    async with replies() as (_, owner, reply), asyncio.timeout(5):
        monkeypatch.setattr(owner._transport, "request", http)
        for volatile, expected, overlap in [(False, 8, 1), (True, 4, 4)]:
            calls = max_in_flight = 0
            async with asyncio.TaskGroup() as tasks:
                for i in range(4):
                    tasks.create_task(reply(notice(i), volatile=volatile))
                for _ in range(expected // overlap):
                    for release in [await arrived.get() for _ in range(overlap)]:
                        release.set()
            assert (calls, max_in_flight) == (expected, overlap)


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

    async with replies() as (_, owner, reply):
        monkeypatch.setattr(owner._transport, "request", http)
        with owner._store.transaction():
            retained = owner._crypto.enqueue_query({USER})
        async with owner._crypto_lock, asyncio.timeout(5), asyncio.TaskGroup() as tasks:
            for i in range(24):
                tasks.create_task(reply(notice(i)))
            await ready.wait()
            ratchet = saved_session(owner)
            waiter = tasks.create_task(reply(notice(24)))
            tasks.create_task(reply(notice(25)))
            await asyncio.sleep(0)
            await owner._make_durable()
            assert len(seen) == 24 and saved_session(owner) == ratchet
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
            release.set()
        assert {decrypt(content) for _, content in reversed(seen)} == {*range(24), 25}
        ratchet = saved_session(owner)
        assert owner._crypto._pending()[0] == retained
    async with replies(seed=False) as (_, owner, reply):
        assert saved_session(owner) == ratchet
        assert owner._crypto._pending()[0] == retained
        monkeypatch.setattr(owner._transport, "request", http)
        await reply(notice(26))
        assert decrypt(seen[-1][1]) == 26
        assert len({path for path, _ in seen}) == len(seen) == 26


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason",
    "unknown no_session dirty query late_query wedged to_device wildcard queued".split(),
)
async def test_volatile_fallback(replies, peer, monkeypatch, reason):
    sent = []
    _, keys = peer
    blocked, resume = asyncio.Event(), asyncio.Event()

    async def http(method, path, body, **kwargs):
        assert not kwargs
        sent.append(path)
        if reason == "queued" and "/org.example.notice/" in path:
            blocked.set()
            await resume.wait()
        if "/keys/query" in path:
            return json.dumps(query_body(keys)).encode()
        if "/keys/claim" in path:
            key = dict([next(iter(keys["one_time_keys"].items()))])
            return json.dumps({"one_time_keys": {PEER: {"OTHER": key}}}).encode()
        return b"{}"

    seed = reason not in {"unknown", "no_session"}
    async with replies(seed=seed) as (client, owner, reply), asyncio.timeout(5):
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
            elif reason in {"to_device", "wildcard", "queued"}:
                user = USER if reason == "queued" else PEER
                device_id = "*" if reason == "wildcard" else "OTHER"
                olm.account.shared = True  # No unrelated key upload in maintenance.
                crypto.enqueue_to_device(
                    "org.example.notice", {"messages": {user: {device_id: {}}}}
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
        async with asyncio.TaskGroup() as tasks:
            if reason == "queued":
                tasks.create_task(owner._maintain_crypto())
                await blocked.wait()
                device = olm.device_store[PEER]["OTHER"]
                with owner._store.transaction():
                    olm._queue_dummy_message(
                        olm.session_store.get(device.curve25519), device
                    )
                asyncio.get_running_loop().call_soon(resume.set)
            assert isinstance(await reply(notice()), ToDeviceResponse)
        assert any("/keys/query" in path for path in sent)
        assert sum("/m.room.encrypted/" in path for path in sent) == (
            2 if reason == "queued" else 1
        )
        assert "/m.room.encrypted/" in sent[-1]
        assert owner._crypto._pending() is None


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
        assert client.client_session is None


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["delete", "close"])
async def test_volatile_rechecks_after_intervening_commit(replies, monkeypatch, change):
    async def send(request):
        return web.json_response({})

    async with homeserver(None, membership=send) as (url, requests):
        async with (
            replies(url) as (client, owner, reply),
            asyncio.timeout(5),
            asyncio.TaskGroup() as tasks,
        ):
            transaction = owner._outbound.async_transaction
            release = None
            device = client.olm.device_store[PEER]["OTHER"]

            async def invalidate():
                if change == "delete":
                    device.deleted = True
                else:
                    client.olm.users_for_key_query.add(PEER)
                    await client.close()
                release.set()

            @asynccontextmanager
            async def intervening_commit():
                nonlocal release
                monkeypatch.setattr(owner._outbound, "async_transaction", transaction)
                if change == "delete":
                    async with transaction():
                        yield
                started, release, _ = held_commit(monkeypatch, owner._store)
                tasks.create_task(publish(owner._store))
                assert await asyncio.to_thread(started.wait, 5)
                tasks.create_task(invalidate())
                if change == "close":
                    async with transaction():
                        yield

            monkeypatch.setattr(
                owner._outbound, "async_transaction", intervening_commit
            )
            try:
                match = (
                    "unavailable or blocked" if change == "delete" else "closed before"
                )
                with pytest.raises(LocalProtocolError, match=match):
                    await reply(notice())
                assert not requests
                assert not owner.poisoned
                assert client.client_session is None
            finally:
                if release is not None:
                    release.set()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "action",
    "retry cancel close close_owner delete rotate http_error invalid".split(),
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
                    elif action == "rotate":
                        client.olm.device_store[PEER]["OTHER"].curve25519 = "new key"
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
        async with replies(url, seed=False) as (_, owner, _):
            assert owner._crypto._pending() is None
    assert asyncio.all_tasks() <= baseline
