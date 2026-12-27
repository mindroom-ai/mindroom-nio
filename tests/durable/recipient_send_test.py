"""Fresh encryption recipients do not replace the durable room projection."""

import asyncio
import json

import pytest
import vodozemac
from aiohttp import web
from unpaddedbase64 import decode_base64

from nio import AsyncClient
from nio.crypto import Olm
from nio.durable.model import RecordKind
from nio.durable.transport import HttpError
from nio.exceptions import (
    LocalProtocolError,
    MembersSyncError,
    RoomRecipientsChangedError,
)
from nio.responses import JoinedMembersError, KeysQueryResponse, RoomSendResponse
from nio.rooms import MatrixRoom
from nio.store import SqliteMemoryStore

from .client_test import ROOM, USER, client, open_session, response
from .crypto_test import publish_account, queue_dummy
from .recovery_test import limited, member
from .runner_test import homeserver
from .sliding_test import settings, settle, window

ENCRYPTION = {
    "type": "m.room.encryption",
    "state_key": "",
    "sender": USER,
    "event_id": "$encryption",
    "origin_server_ts": 1,
    "content": {"algorithm": "m.megolm.v1.aes-sha2"},
}


async def emit_room_event(nio_client, operation, sent, content, tx_id):
    if operation == "room_send":
        result = await nio_client.room_send(
            ROOM,
            "m.room.message",
            content,
            tx_id=tx_id,
            ignore_unverified_devices=True,
        )
        assert isinstance(result, RoomSendResponse)
        assert result.event_id == "$sent"
    else:
        sent.append(
            await nio_client.room_encrypt(
                ROOM, "m.room.message", content, ignore_unverified_devices=True
            )
        )


async def expect_denied(request):
    with pytest.raises(HttpError) as failure:
        await request
    assert failure.value.status == 403


def inbound_room_key(account, share_message):
    encrypted = share_message["ciphertext"][account.identity_keys["curve25519"]]
    message = vodozemac.AnyOlmMessage.from_parts(
        encrypted["type"], decode_base64(encrypted["body"])
    )
    _, clear = account.create_inbound_session(share_message["sender_key"], message)
    share = json.loads(clear)
    assert share["type"] == "m.room_key"
    return vodozemac.InboundGroupSession(
        vodozemac.SessionKey(share["content"]["session_key"])
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["room_send", "room_encrypt"])
@pytest.mark.parametrize(
    "query_case",
    [
        "direct",
        "maintenance-first",
        "partial",
        "maintenance-fails",
        "retained-other-user",
        "shared-with-retained",
    ],
)
async def test_room_send_uses_fresh_recipients_without_replacing_room_members(
    tmp_path, operation, query_case
):
    recipient = "@peer:example.org"
    unrelated = "@unrelated:example.org"
    omitted = {"@omitted:example.org"} if query_case == "partial" else set()
    recipients = {recipient} | omitted
    peer = Olm(recipient, "OTHER", SqliteMemoryStore(recipient, "OTHER"))
    keys = peer.share_keys()
    device_keys = {recipient: {"OTHER": keys["device_keys"]}, unrelated: {}}
    expected_queries = {
        "maintenance-fails": [{recipient}, {recipient}],
        "retained-other-user": [{unrelated}, {unrelated}, {recipient}],
        "shared-with-retained": [{recipient}, {unrelated}],
    }.get(query_case, [recipients])
    queries = []
    sent = []
    shared = []
    maintenance = None
    content = {"msgtype": "m.text", "body": "fresh recipient secret"}

    async def query(request):
        requested = set((await request.json())["device_keys"])
        queries.append(requested)
        if (
            query_case in ("maintenance-fails", "retained-other-user")
            and len(queries) == 1
        ) or (query_case == "shared-with-retained" and unrelated in requested):
            return web.json_response({"errcode": "M_FORBIDDEN"}, status=403)
        if len(queries) > len(expected_queries):
            return web.Response(status=400)
        return web.json_response(
            {
                "device_keys": {
                    user: device_keys[user] for user in requested & device_keys.keys()
                },
                "failures": {},
            }
        )

    async def http(request):
        nonlocal maintenance
        if request.path.endswith("/joined_members"):
            if query_case in ("maintenance-first", "maintenance-fails"):
                # Queue maintenance while preparation holds the crypto lock.
                started = asyncio.Event()

                async def maintain():
                    started.set()
                    if query_case == "maintenance-fails":
                        await expect_denied(session._outbound.maintain())
                    else:
                        await session._outbound.maintain()

                maintenance = asyncio.create_task(maintain())
                await started.wait()
            return web.json_response(
                {"joined": {user: {"display_name": None} for user in recipients}}
            )
        if request.path.endswith("/keys/claim"):
            assert (await request.json())["one_time_keys"] == {
                recipient: {"OTHER": "signed_curve25519"}
            }
            key_id = next(iter(keys["one_time_keys"]))
            return web.json_response(
                {
                    "one_time_keys": {
                        recipient: {"OTHER": {key_id: keys["one_time_keys"][key_id]}}
                    },
                    "failures": {},
                }
            )
        if "/sendToDevice/m.room.encrypted/" in request.path:
            messages = (await request.json())["messages"]
            assert set(messages) == {recipient}
            shared.append(messages[recipient]["OTHER"])
            return web.json_response({})
        if "/send/m.room.encrypted/" in request.path:
            sent.append(await request.json())
            return web.json_response({"event_id": "$sent"})
        raise AssertionError(request.path)

    async with homeserver(None, query=query, membership=http) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        room = MatrixRoom(ROOM, USER, encrypted=True)
        room.add_member("@old:example.org", "Old", None)
        nio_client.rooms[ROOM] = room

        async def emit(tx_id="fresh-send"):
            await emit_room_event(nio_client, operation, sent, content, tx_id)

        try:
            if query_case == "retained-other-user":
                # The joined-members lookup will put the peer due separately.
                await expect_denied(nio_client.keys_query({unrelated}))
            elif query_case == "shared-with-retained":
                await emit("pre-share")
                assert not nio_client.olm.should_share_group_session(ROOM)
                await expect_denied(nio_client.keys_query({unrelated}))
                assert not nio_client.should_query_keys
            await emit()
            if maintenance is not None:
                await maintenance
            assert len(shared) == 1
            inbound = inbound_room_key(peer.account, shared[0])
            assert len(sent) == (2 if query_case == "shared-with-retained" else 1)
            for event in sent:
                assert event["algorithm"] == "m.megolm.v1.aes-sha2"
                plaintext = inbound.decrypt(
                    vodozemac.MegolmMessage.from_base64(event["ciphertext"])
                ).plaintext
                assert json.loads(plaintext) == {
                    "room_id": ROOM,
                    "type": "m.room.message",
                    "content": content,
                }
            assert queries == expected_queries
            assert nio_client.olm.users_for_key_query == omitted
            assert not session.poisoned
            assert not room.members_synced
            assert set(room.users) == {"@old:example.org"}
        finally:
            if maintenance is not None:
                await asyncio.gather(maintenance, return_exceptions=True)
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["room_send", "room_encrypt"])
@pytest.mark.parametrize("query_fails", [True, False], ids=["replay", "in-flight"])
async def test_failed_maintenance_query_rotates_shared_room_for_new_device(
    tmp_path, operation, query_fails
):
    recipient = "@peer:example.org"
    devices = {
        device: Olm(recipient, device, SqliteMemoryStore(recipient, device))
        for device in ("OLD", "NEW")
    }
    keys = {device: peer.share_keys() for device, peer in devices.items()}
    queries = 0
    sent = []
    shares = []
    query_started, release_query = asyncio.Event(), asyncio.Event()

    async def query(request):
        nonlocal queries
        assert set((await request.json())["device_keys"]) == {recipient}
        queries += 1
        if queries == 2 and query_fails:
            return web.json_response({"errcode": "M_FORBIDDEN"}, status=403)
        if queries == 2:
            query_started.set()
            await release_query.wait()
        device = "OLD" if queries == 1 else "NEW"
        return web.json_response(
            {"device_keys": {recipient: {device: keys[device]["device_keys"]}}}
        )

    async def claim(request):
        device = "OLD" if queries == 1 else "NEW"
        assert (await request.json())["one_time_keys"] == {
            recipient: {device: "signed_curve25519"}
        }
        key_id, key = next(iter(keys[device]["one_time_keys"].items()))
        return web.json_response(
            {"one_time_keys": {recipient: {device: {key_id: key}}}}
        )

    async def http(request):
        if request.path.endswith("/joined_members"):
            return web.json_response({"joined": {recipient: {}}})
        if "/sendToDevice/m.room.encrypted/" in request.path:
            shares.append((await request.json())["messages"][recipient])
            return web.json_response({})
        if "/send/m.room.encrypted/" in request.path:
            sent.append(await request.json())
            return web.json_response({"event_id": "$sent"})
        raise AssertionError(request.path)

    async with homeserver(None, query=query, claim=claim, membership=http) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        nio_client.rooms[ROOM] = MatrixRoom(ROOM, USER, encrypted=True)

        async def emit(body):
            content = {"msgtype": "m.text", "body": body}
            await emit_room_event(nio_client, operation, sent, content, body)

        try:
            await emit("before")
            assert not nio_client.olm.should_share_group_session(ROOM)
            await session._accept_response(
                json.dumps(
                    {"next_batch": "devices", "device_lists": {"changed": [recipient]}}
                ).encode()
            )
            await settle(session)
            await session._make_durable()
            assert nio_client.should_query_keys
            assert not nio_client.olm.should_share_group_session(ROOM)

            async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
                if query_fails:
                    async with session._crypto_lock:
                        # Preparation queues for the cached roster first.
                        tasks.create_task(emit("after"))
                        await asyncio.sleep(0)
                        tasks.create_task(expect_denied(session._outbound.maintain()))
                        await asyncio.sleep(0)
                else:
                    tasks.create_task(session._outbound.maintain())
                    try:
                        await query_started.wait()
                        sending = tasks.create_task(emit("after"))
                        done, _ = await asyncio.wait({sending}, timeout=0.1)
                        assert not done and len(sent) == 1
                    finally:
                        release_query.set()

            before, after = sent
            assert before["session_id"] != after["session_id"]
            assert queries == (3 if query_fails else 2)
            assert [set(share) for share in shares] == [{"OLD"}, {"NEW"}]
            old = inbound_room_key(devices["OLD"].account, shares[0]["OLD"])
            new = inbound_room_key(devices["NEW"].account, shares[1]["NEW"])
            original = vodozemac.MegolmMessage.from_base64(before["ciphertext"])
            assert json.loads(old.decrypt(original).plaintext)["content"] == {
                "msgtype": "m.text",
                "body": "before",
            }
            ciphertext = vodozemac.MegolmMessage.from_base64(after["ciphertext"])
            with pytest.raises(vodozemac.MegolmDecryptionException):
                old.decrypt(ciphertext)
            assert json.loads(new.decrypt(ciphertext).plaintext)["content"] == {
                "msgtype": "m.text",
                "body": "after",
            }
        finally:
            await session.close()
            await nio_client.close()
            for peer in devices.values():
                peer.store.database.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("refused", [False, True], ids=["changed", "refused"])
async def test_public_read_discards_roster_from_inflight_lookup(
    tmp_path, monkeypatch, refused
):
    locked_lookup, release, public_fetched = (asyncio.Event() for _ in range(3))
    first, departed = "@first:example.org", "@departed:example.org"
    lookups = 0
    shares = []

    async def http(request):
        nonlocal lookups
        if request.path.endswith("/joined_members"):
            lookups += 1
            if lookups == 1:
                locked_lookup.set()
                await release.wait()
                return web.json_response({"joined": {first: {}, departed: {}}})
            if lookups == 2 and refused:
                return web.json_response({"errcode": "M_FORBIDDEN"}, status=403)
            return web.json_response({"joined": {first: {}}})
        if "/sendToDevice/m.room.encrypted/" in request.path:
            shares.append(set((await request.json())["messages"]))
            return web.json_response({})
        assert "/send/m.room.encrypted/" in request.path
        return web.json_response({"event_id": "$sent"})

    async with homeserver(None, membership=http) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        nio_client.rooms[ROOM] = MatrixRoom(ROOM, USER, encrypted=True)
        with session._outbound.transaction():
            publish_account(nio_client.olm)
            for user in (first, departed):
                _, device = queue_dummy(nio_client.olm, user_id=user)
                nio_client.verify_device(device)
                nio_client.olm.tracked_users.add(user)
            nio_client.olm.outgoing_to_device_messages.clear()
            session._crypto.capture()
        fetch = session._outbound._fetch_members
        reading = None

        async def observe_fetch(*args, **kwargs):
            try:
                return await fetch(*args, **kwargs)
            finally:
                if asyncio.current_task() is reading:
                    public_fetched.set()

        monkeypatch.setattr(session._outbound, "_fetch_members", observe_fetch)
        try:
            async with asyncio.timeout(3):
                async with asyncio.TaskGroup() as tasks:
                    tasks.create_task(session._outbound.ensure_members(ROOM))
                    try:
                        await locked_lookup.wait()
                        reading = tasks.create_task(nio_client.joined_members(ROOM))
                        await public_fetched.wait()
                    finally:
                        release.set()
                result = reading.result()
                if refused:
                    assert isinstance(result, JoinedMembersError)
                    assert result.http_status == 403
                else:
                    assert {member.user_id for member in result.members} == {first}
                await emit_room_event(
                    nio_client, "room_send", [], {"body": "after read"}, "after-read"
                )
                assert shares == [{first}]
                assert lookups == 3
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("already_invited", [False, True], ids=["new", "invited"])
async def test_public_membership_race_keeps_recipient_cache(tmp_path, already_invited):
    started, release = asyncio.Event(), asyncio.Event()
    newcomer = "@new:example.org"
    joined = {USER: {}}
    invites = [member("$invite", "invite", newcomer)] if already_invited else []
    hold = False

    async def http(request):
        assert request.path.endswith("/joined_members")
        reply = web.json_response({"joined": joined})
        if hold:
            started.set()
            await release.wait()
        return reply

    async def invited(_):
        return web.json_response({"chunk": invites})

    async with homeserver(None, membership=http, invites=invited) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, config=settings())
        cache = session._outbound.member_cache
        try:
            await session._accept_response(
                window(state=[member("$join", "join"), *invites])
            )
            await settle(session)
            if already_invited:
                assert newcomer in nio_client.rooms[ROOM].invited_users
                await session._outbound.ensure_members(ROOM)
                cached = cache[ROOM]
                assert set(cached) == {USER, newcomer}
            async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:

                async def read():
                    with pytest.raises(
                        RoomRecipientsChangedError,
                        match="^room membership changed during lookup$",
                    ):
                        await nio_client.joined_members(ROOM)

                hold = True
                tasks.create_task(read())
                try:
                    await started.wait()
                    await session._accept_response(
                        window(
                            pos="p2",
                            initial=False,
                            state=[member("$new", "join", newcomer)],
                        )
                    )
                    await settle(session)
                    assert newcomer not in nio_client.rooms[ROOM].invited_users
                    joined[newcomer] = {}
                    invites.clear()
                    if not already_invited:
                        hold = False
                        await session._outbound.ensure_members(ROOM)
                        cached = cache[ROOM]
                        assert set(cached) == {USER, newcomer}
                finally:
                    release.set()
            assert cache[ROOM] is cached
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_refused_public_lookup_invalidates_queued_group_share(tmp_path):
    claim_started, release_claim = asyncio.Event(), asyncio.Event()
    recipient = "@peer:example.org"
    peer = Olm(recipient, "OTHER", SqliteMemoryStore(recipient, "OTHER"))
    keys = peer.share_keys()

    async def claim(_):
        claim_started.set()
        await release_claim.wait()
        return web.json_response(
            {"one_time_keys": {recipient: {"OTHER": keys["one_time_keys"]}}}
        )

    async def http(request):
        assert request.path.endswith("/joined_members")
        return web.json_response({"errcode": "M_FORBIDDEN"}, status=403)

    async with homeserver(None, claim=claim, membership=http) as (url, requests):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        nio_client.rooms[ROOM] = MatrixRoom(ROOM, USER, encrypted=True)
        session._outbound.member_cache[ROOM] = [recipient]
        with session._outbound.transaction():
            keys_response = KeysQueryResponse.from_dict(
                {"device_keys": {recipient: {"OTHER": keys["device_keys"]}}}
            )
            nio_client._handle_olm_response(keys_response)
            nio_client.verify_device(nio_client.device_store[recipient]["OTHER"])
        try:
            async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:

                async def share():
                    with pytest.raises(
                        RoomRecipientsChangedError, match="while sharing"
                    ):
                        await nio_client.share_group_session(ROOM)

                tasks.create_task(share())
                try:
                    await claim_started.wait()
                    result = await nio_client.joined_members(ROOM)
                    assert (
                        isinstance(result, JoinedMembersError)
                        and result.http_status == 403
                    )
                finally:
                    release_claim.set()
            assert not any("/sendToDevice/" in path for path, _ in requests)
            with pytest.raises(HttpError, match="status=403"):
                await nio_client.share_group_session(ROOM)
        finally:
            await session.close()
            await nio_client.close()
            peer.store.database.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "race",
    [
        "duplicate-at-lookup",
        "join-at-lookup-with-complete-members",
        "query-fails-at-retry",
        "equal-lookups-with-already-shared-session",
        "leave-at-claim",
        "leave-at-wait-with-complete-members",
        "two-joins-while-waiting",
        "two-joins-while-waiting-with-complete-members",
        "echo-at-claim-and-share",
        "echo-after-send",
        "echo-after-send-with-complete-members",
        "history-loss-before-send",
        "join-at-share",
        "retry-applies-share-policy",
        "repeated",
    ],
)
async def test_room_send_with_sliding_membership_updates(tmp_path, monkeypatch, race):
    recipient, other = "@peer:example.org", "@other:example.org"
    members = {USER, recipient}
    own_join = member("$join", "join")
    other_join = member("$other-join", "join", other)
    peer_join = member("$peer", "join", recipient)
    state = [own_join, peer_join, ENCRYPTION]
    if race == "leave-at-claim":
        members.add(other)
        state.append(other_join)
    keys = {
        user: Olm(user, "OTHER", SqliteMemoryStore(user, "OTHER")).share_keys()
        for user in (recipient, other)
    }
    lookups = 0
    queries = []
    shares = []
    sent = []
    tasks = []
    same_lookup = race == "equal-lookups-with-already-shared-session"
    complete = race.endswith("-with-complete-members")
    join_at_lookup = race == "join-at-lookup-with-complete-members"
    echo_during_share = race == "echo-at-claim-and-share"
    echo_after_send = race.startswith("echo-after-send")
    leave_at_wait = race == "leave-at-wait-with-complete-members"
    two_joins = race.startswith("two-joins-while-waiting")

    async def start_task(coro):
        started = asyncio.Event()

        async def run():
            started.set()
            return await coro

        task = asyncio.create_task(run())
        tasks.append(task)
        await started.wait()
        return task

    async def sync(event, pos):
        await session._accept_response(window(pos=pos, initial=False, state=[event]))
        await settle(session)

    async def query(request):
        requested = (await request.json())["device_keys"]
        queries.append(set(requested))
        if race == "query-fails-at-retry" or (leave_at_wait and len(queries) > 1):
            if leave_at_wait:
                assert set(requested) == {other}
            return web.json_response(
                {"errcode": "M_FORBIDDEN", "error": "Denied"}, status=403
            )
        if same_lookup and len(queries) == 2:
            # A new device-list notification makes a spurious retry observable.
            nio_client.olm.users_for_key_query.add(recipient)
        return web.json_response(
            {
                "device_keys": {
                    user: {"OTHER": keys[user]["device_keys"]} if user in keys else {}
                    for user in requested
                },
                "failures": {},
            }
        )

    async def http(request):
        nonlocal lookups
        if request.path.endswith("/joined_members"):
            lookups += 1
            joined = {user: {} for user in members}
            if (race == "repeated" and lookups <= 2) or (
                race in ("duplicate-at-lookup", "query-fails-at-retry") and lookups == 1
            ):
                await sync(own_join, f"lookup-{lookups}")
            if join_at_lookup:
                await sync(other_join, "lookup-join")
            if same_lookup and lookups == 2:
                joined = dict(reversed(tuple(joined.items())))
            return web.json_response({"joined": joined})
        if request.path.endswith("/messages") and race == "history-loss-before-send":
            return web.json_response(
                {"errcode": "M_FORBIDDEN", "error": "history unavailable"}, status=403
            )
        if request.path.endswith("/keys/claim"):
            requested = (await request.json())["one_time_keys"]
            if echo_during_share:
                await sync(peer_join, "during-claim")
            if race == "leave-at-claim" and other in members:
                assert other in requested
                members.remove(other)
                await sync(member("$leave", "leave", other), "leave")
            return web.json_response(
                {
                    "one_time_keys": {
                        user: {"OTHER": keys[user]["one_time_keys"]}
                        for user in requested
                    },
                    "failures": {},
                }
            )
        if "/sendToDevice/m.room.encrypted/" in request.path:
            shares.append(set((await request.json())["messages"]))
            if echo_during_share:
                await sync(own_join, f"during-share-{len(shares)}")
            if (
                race in ("join-at-share", "retry-applies-share-policy")
                and len(shares) == 1
            ):
                members.add(other)
                await sync(other_join, "during-share")
            return web.json_response({})
        if "/send/" in request.path:
            sent.append((request.path, await request.json()))
            return web.json_response({"event_id": "$sent"})
        raise AssertionError(request.path)

    class PolicyClient(AsyncClient):
        share_attempts = 0

        async def share_group_session(self, room_id, ignore_unverified_devices=False):
            self.share_attempts += 1
            if self.share_attempts == 2:
                raise LocalProtocolError("subclass denied key sharing")
            return await super().share_group_session(room_id, ignore_unverified_devices)

    async with homeserver(None, query=query, membership=http) as (url, _):
        if race == "retry-applies-share-policy":
            nio_client = PolicyClient(url, USER, "ALICE")
            nio_client.restore_login(USER, "ALICE", "test-token")
        else:
            nio_client = client()
            nio_client.homeserver = url
        session = open_session(
            tmp_path,
            nio_client,
            config=settings(
                room_subscriptions={
                    ROOM: {"required_state": [["m.room.member", "$LAZY"]]}
                }
            ),
        )
        try:
            await session._accept_response(window(state=state))
            await settle(session)
            if complete:
                nio_client.rooms[ROOM].members_synced = True
            if two_joins or (complete and echo_after_send):
                await nio_client.keys_query()
            if two_joins:
                if not complete:
                    await session._outbound.ensure_members(ROOM)
                third = "@third:example.org"
                first, second = asyncio.Event(), asyncio.Event()
                nio_client.sharing_session[ROOM] = first

                async def first_share_ends():
                    members.add(other)
                    await sync(other_join, "first-join")
                    nio_client.sharing_session[ROOM] = second
                    first.set()

                async def second_share_ends():
                    members.add(third)
                    await sync(member("$third-join", "join", third), "second-join")
                    nio_client.sharing_session.pop(ROOM).set()

                monkeypatch.setattr(first, "wait", first_share_ends)
                monkeypatch.setattr(second, "wait", second_share_ends)
            if leave_at_wait:
                # Track the unrelated user's devices without adding them to this room.
                await nio_client.keys_query({USER, recipient, other})
                sharing = asyncio.Event()
                nio_client.sharing_session[ROOM] = sharing

                async def finish_share_after_leave():
                    members.remove(recipient)
                    update = json.loads(
                        window(
                            pos="leave",
                            initial=False,
                            state=[member("$leave", "leave", recipient)],
                        )
                    )
                    update["extensions"]["e2ee"] = {
                        "device_lists": {"changed": [other], "left": []}
                    }
                    await session._accept_response(json.dumps(update).encode())
                    await settle(session)
                    assert set(nio_client.rooms[ROOM].users) == {USER}
                    assert nio_client.olm.users_for_key_query == {other}
                    nio_client.sharing_session.pop(ROOM).set()

                monkeypatch.setattr(sharing, "wait", finish_share_after_leave)

            async def send_notice(tx_id="notice"):
                return await nio_client.room_send(
                    ROOM,
                    "m.room.message",
                    {"msgtype": "m.notice", "body": "secret notice"},
                    tx_id=tx_id,
                    ignore_unverified_devices=True,
                )

            if join_at_lookup:
                with pytest.raises(RoomRecipientsChangedError, match="during lookup"):
                    await nio_client.joined_members(ROOM)
                assert lookups == 1
                return
            if same_lookup:
                assert isinstance(await send_notice("first"), RoomSendResponse)
                assert not nio_client.olm.should_share_group_session(
                    ROOM, nio_client._room_shares_history(ROOM)
                )
                nio_client.olm.users_for_key_query.add(recipient)
                async with session._crypto_lock:
                    sending = await start_task(send_notice())
                    refresh = await start_task(nio_client.joined_members(ROOM))
                assert isinstance(await sending, RoomSendResponse)
                await refresh
                assert queries == [{USER, recipient}, {recipient}]
                assert shares == [{recipient}]
                assert [path.rsplit("/", 2)[-2:] for path, _ in sent] == [
                    ["m.room.encrypted", "first"],
                    ["m.room.encrypted", "notice"],
                ]
                assert sent[0][1]["session_id"] == sent[1][1]["session_id"]
            elif race == "query-fails-at-retry":
                with pytest.raises(LocalProtocolError, match="status=403"):
                    await send_notice()
                assert queries == [{USER, recipient}]
                assert not shares and not sent
            elif race == "repeated":
                with pytest.raises(RoomRecipientsChangedError):
                    await send_notice()
                assert not shares and not sent
            elif race == "retry-applies-share-policy":
                with pytest.raises(LocalProtocolError, match="subclass denied"):
                    await send_notice()
                assert shares == [{recipient}]
                assert not sent
            else:
                result = await send_notice()
                assert isinstance(result, RoomSendResponse)
                assert result.event_id == "$sent"
                if leave_at_wait:
                    assert not shares
                    assert queries == [{USER, recipient, other}]
                elif two_joins:
                    assert first.is_set() and second.is_set()
                    assert shares == [{recipient}]
                elif race == "join-at-share":
                    assert shares == [{recipient}, {recipient, other}]
                else:
                    assert shares == [{recipient}]
                [(path, payload)] = sent
                assert path.endswith("/send/m.room.encrypted/notice")
                assert payload["algorithm"] == "m.megolm.v1.aes-sha2"
                assert payload["ciphertext"]
                assert "body" not in payload
            if race == "history-loss-before-send":
                # The peer left in the gap; the tail only echoes our join.
                members.remove(recipient)
                gap = json.loads(
                    window("$gap", pos="p2", initial=False, prev_batch="w2")
                )
                gap["rooms"][ROOM]["limited"] = True
                await session._accept_response(json.dumps(gap).encode())
                await session._recovery.advance()
                loss = await session.next_batch()
                assert loss and loss.records[0].kind is RecordKind.LOSS
                assert nio_client.olm.should_share_group_session(ROOM)
                await session.ack(loss)
                await session._recovery.advance()
                await settle(session)
                assert isinstance(await send_notice("after-gap"), RoomSendResponse)
                assert lookups == 2
                assert sent[1][1]["session_id"] != sent[0][1]["session_id"]
                assert shares == [{recipient}]
            if echo_after_send:
                await sync(own_join, "own-echo")
                await sync(peer_join, "peer-echo")
                assert isinstance(await send_notice("edit"), RoomSendResponse)
                assert sent[1][1]["session_id"] == sent[0][1]["session_id"]
                assert shares == [{recipient}]
                if complete:
                    await sync(member("$leave", "leave", recipient), "leave")
                    assert isinstance(
                        await send_notice("after-leave"), RoomSendResponse
                    )
                    assert sent[2][1]["session_id"] != sent[1][1]["session_id"]
                    assert shares == [{recipient}]
            expected_lookups = 1 if echo_during_share or echo_after_send else 2
            assert lookups == (0 if complete else expected_lookups)
        finally:
            await asyncio.gather(*tasks, return_exceptions=True)
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_room_send_retry_stops_after_recovery_observes_own_leave(tmp_path):
    peer = "@peer:example.org"
    lookups = 0

    async def observe_leave():
        await session._accept_response(limited(section="leave"))
        await session._recovery.advance()
        # Recovery has committed the leave but has not reached the tail.
        assert session._metadata[ROOM]["membership"] == "leave"
        assert nio_client.rooms[ROOM].encrypted

    async def http(request):
        nonlocal lookups
        if request.path.endswith("/joined_members"):
            lookups += 1
            if lookups == 1:
                await observe_leave()
            return web.json_response({"joined": {USER: {}, peer: {}}})
        if request.path.endswith("/messages"):
            return web.json_response(
                {"start": "s1", "end": "tail", "chunk": [member("$leave", "leave")]}
            )
        if "/send/" in request.path:
            return web.json_response({"event_id": "$sent"})
        if "/sendToDevice/" in request.path:
            return web.json_response({})
        raise AssertionError(request.path)

    async with homeserver(None, membership=http) as (url, requests):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        try:
            initial = json.loads(response(messages=0))
            initial["rooms"]["join"][ROOM]["state"]["events"].append(ENCRYPTION)
            await session._accept_response(
                json.dumps(initial).encode(), full_state=True
            )
            await settle(session)
            with session._outbound.transaction():
                publish_account(nio_client.olm)
                _, device = queue_dummy(nio_client.olm, user_id=peer)
                nio_client.verify_device(device)
                nio_client.olm.tracked_users.add(peer)
                nio_client.olm.outgoing_to_device_messages.clear()
                session._crypto.capture()
            with pytest.raises(LocalProtocolError, match="No longer joined"):
                await nio_client.room_send(
                    ROOM, "m.room.message", {"msgtype": "m.notice", "body": "secret"}
                )
            assert not any(
                "/send/" in path or "/sendToDevice/" in path for path, _ in requests
            )
            assert lookups == 1
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("refresh", ["remove", "add", "profile", "uncached-remove"])
async def test_recipient_refresh_rotates_only_for_changed_or_unknown_members(
    tmp_path, refresh
):
    first, second = "@first:example.org", "@second:example.org"
    members = [first] if refresh == "add" else [first, second]
    sent = []
    shares = []
    lookups = 0

    async def http(request):
        nonlocal lookups
        if request.path.endswith("/joined_members"):
            lookups += 1
            return web.json_response(
                {
                    "joined": {
                        user: {"display_name": f"Name {len(sent)}", "avatar_url": None}
                        for user in members
                    }
                }
            )
        if "/sendToDevice/m.room.encrypted/" in request.path:
            shares.append((await request.json())["messages"])
            return web.json_response({})
        if "/send/m.room.encrypted/" in request.path:
            sent.append(await request.json())
            return web.json_response({"event_id": f"$sent-{len(sent)}"})
        raise AssertionError(request.path)

    async with homeserver(None, membership=http) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client)
        with session._outbound.transaction():
            publish_account(nio_client.olm)
            peers = {}
            for user in (first, second):
                peers[user], device = queue_dummy(nio_client.olm, user_id=user)
                nio_client.verify_device(device)
            nio_client.olm.outgoing_to_device_messages.clear()
            session._crypto.capture()
        room = MatrixRoom(ROOM, USER, encrypted=True)
        room.add_member("@historical:example.org", "Historical", None)
        nio_client.rooms[ROOM] = room
        try:
            await nio_client.room_send(
                ROOM, "m.room.message", {"msgtype": "m.text", "body": "before"}
            )
            content = shares[0][first]["OTHER"]
            ciphertext = content["ciphertext"][peers[first].identity_keys["curve25519"]]
            _, clear = peers[first].create_inbound_session(
                content["sender_key"],
                vodozemac.AnyOlmMessage.from_parts(
                    ciphertext["type"], decode_base64(ciphertext["body"])
                ),
            )
            inbound = vodozemac.InboundGroupSession(
                vodozemac.SessionKey(json.loads(clear)["content"]["session_key"])
            )
            assert (
                json.loads(
                    inbound.decrypt(
                        vodozemac.MegolmMessage.from_base64(sent[0]["ciphertext"])
                    ).plaintext
                )["content"]["body"]
                == "before"
            )

            if refresh == "uncached-remove":
                session._outbound.member_cache.pop(ROOM)
                members = []
            elif refresh == "remove":
                members = [second]
            else:
                # Same members, reversed and renamed, must keep their session.
                members = [second, first]
            await nio_client.joined_members(ROOM)
            assert lookups == 2
            if refresh != "profile":
                assert ROOM not in session._outbound.member_cache
            await nio_client.room_send(
                ROOM, "m.room.message", {"msgtype": "m.text", "body": "after"}
            )
            assert lookups == (2 if refresh == "profile" else 3)
            assert set(room.users) == {"@historical:example.org"}
            assert not room.members_synced
            if refresh == "profile":
                assert sent[1]["session_id"] == sent[0]["session_id"]
                assert len(shares) == 1
            else:
                assert sent[1]["session_id"] != sent[0]["session_id"]
                if members:
                    assert len(shares) == 2
                    assert set(shares[1]) == set(members)
                else:
                    assert len(shares) == 1
                with pytest.raises(vodozemac.MegolmDecryptionException):
                    inbound.decrypt(
                        vodozemac.MegolmMessage.from_base64(sent[1]["ciphertext"])
                    )
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("membership", ["legacy", "missing", "pending"])
async def test_encrypt_rejects_incomplete_recipient_lookup(tmp_path, membership):
    nio_client = client()
    session = None
    if membership == "legacy":
        nio_client.store = SqliteMemoryStore(USER, "ALICE")
        nio_client.olm = Olm(USER, "ALICE", nio_client.store)
    else:
        session = open_session(tmp_path, nio_client)
        if membership == "pending":
            session._outbound.member_cache[ROOM] = None
    nio_client.rooms[ROOM] = MatrixRoom(ROOM, USER, encrypted=True)
    try:
        with pytest.raises(MembersSyncError):
            nio_client.encrypt(
                ROOM, "m.room.message", {"msgtype": "m.text", "body": "secret"}
            )
    finally:
        if session is not None:
            await session.close()
        await nio_client.close()
