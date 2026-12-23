"""Sliding windows share durable transactions and chronological recovery."""

import asyncio
import json
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
from aiohttp import web

from nio import Event, TimelineEventProvenance
from nio.durable import DurableSyncConfig, SlidingSyncConfig
from nio.durable.model import RecordKind
from nio.durable.transport import HttpError
from nio.exceptions import LocalProtocolError

from .client_test import ROOM, USER, client, open_session
from .recovery_test import member, message
from .runner_test import drain_sync, empty_json_response, held_polls, homeserver


def settings(**kwargs):
    return DurableSyncConfig(sliding=SlidingSyncConfig(**kwargs))


def window(*ids, pos="p1", initial=True, prev_batch="w1", num_live=0, state=None):
    return json.dumps(
        {
            "pos": pos,
            "rooms": {
                ROOM: {
                    "initial": initial,
                    "membership": "join",
                    "required_state": (
                        [member("$join", "join")] if state is None else state
                    ),
                    "timeline": [message(event_id) for event_id in ids],
                    "prev_batch": prev_batch,
                    "num_live": num_live,
                    "limited": initial,
                }
            },
            "extensions": {"to_device": {"next_batch": "td1", "events": []}},
        }
    ).encode()


async def settle(session):
    records = []
    while batch := await session.next_batch():
        records.extend(batch.records)
        await session.ack(batch)
    with session._store.transaction():
        session._store.finish_input()
    session._recovery.response = None
    return records


@pytest.mark.asyncio
async def test_sliding_request_owns_device_cursor_and_preserves_caller_settings(
    tmp_path,
):
    lists = {
        "small": {"ranges": [[0, 9]], "required_state": [["m.room.member", "$LAZY"]]}
    }
    extensions = {"account_data": {"enabled": True}}
    config = settings(lists=lists, extensions=extensions)
    session = open_session(tmp_path, config=config)
    try:
        method, path, body = session._sliding.request(30_000)
        request = json.loads(body)
        assert method == "POST"
        assert "pos" not in parse_qs(urlsplit(path).query)
        assert parse_qs(urlsplit(path).query)["timeout"] == ["0"]
        assert ["m.room.member", "$ME"] in request["lists"]["small"]["required_state"]
        assert request["extensions"]["to_device"] == {"enabled": True}
        assert request["extensions"]["e2ee"] == {"enabled": True}
        assert lists == {
            "small": {
                "ranges": [[0, 9]],
                "required_state": [["m.room.member", "$LAZY"]],
            }
        }
        assert extensions == {"account_data": {"enabled": True}}
        await session._accept_response(window("$old"))
        await settle(session)
        request = json.loads(session._sliding.request(30_000)[2])
        assert request["extensions"]["to_device"]["since"] == "td1"
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_reopen_drops_only_connection_position_and_replays_committed_output(
    tmp_path,
):
    session = open_session(tmp_path, config=settings())
    await session._accept_response(window("$old"))
    batch = await session.next_batch()
    await session.close()
    reopened = open_session(tmp_path, config=settings())
    try:
        assert await reopened.next_batch() == batch
        _, path, body = reopened._sliding.request(30_000)
        assert "pos" not in parse_qs(urlsplit(path).query)
        assert json.loads(body)["extensions"]["to_device"]["since"] == "td1"
        assert reopened._sliding.baselines[ROOM]["token"] == "w1"
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_transport_switch_rejects_instead_of_reinterpreting_cursor(tmp_path):
    session = open_session(tmp_path, config=settings())
    await session._accept_response(window("$old"))
    await session.close()
    with pytest.raises(LocalProtocolError, match="transport"):
        open_session(tmp_path)


@pytest.mark.asyncio
@pytest.mark.parametrize("initial", [True, False])
async def test_expanded_window_keeps_older_membership_context_historical(
    tmp_path, initial
):
    """A wider subscription must not replay old membership over a joined baseline."""

    async def sync(request):
        raise AssertionError("captured input must drain without polling")

    async def history(request):
        assert request.query["from"] == "w2"
        assert request.query["to"] == "w1"
        return web.json_response({"start": "w2", "chunk": []})

    async with homeserver(sync, membership=history) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, settings())
        first = json.loads(window("$old", prev_batch="w2"))
        first["rooms"][ROOM]["timeline"].insert(0, member("$join", "join"))
        await session._accept_response(json.dumps(first).encode())
        await settle(session)
        nio_client.olm.create_outbound_group_session(ROOM)
        outbound = nio_client.olm.outbound_group_sessions[ROOM]
        session._outbound.member_cache[ROOM] = [USER]
        wider = json.loads(
            window("$warm", pos="p2", initial=initial, prev_batch="w1", num_live=1)
        )
        if initial:
            wider["rooms"][ROOM].pop("num_live")
        else:
            wider["rooms"][ROOM]["required_state"] = []
        wider["rooms"][ROOM]["limited"] = False
        wider["rooms"][ROOM]["timeline"] = [
            message("$ancient"),
            member("$leave", "leave"),
            member("$invite", "invite"),
            member("$join", "join"),
            message("$old"),
            message("$warm"),
        ]
        await session._capture_response(json.dumps(wider).encode())
        session._quiescing = True
        runner = asyncio.create_task(session.run())
        try:
            records = await drain_sync(session)
            await runner
            timeline = {
                record.source["event_id"]: record
                for record in records
                if record.kind is RecordKind.TIMELINE
            }
            assert timeline["$warm"].provenance is (
                TimelineEventProvenance.RECOVERED
                if initial
                else TimelineEventProvenance.LIVE
            )
            assert timeline["$warm"].membership_epoch == 0
            assert timeline["$ancient"].provenance is TimelineEventProvenance.HISTORY
            assert timeline["$leave"].provenance is TimelineEventProvenance.HISTORY
            assert timeline["$invite"].membership is None
            if not initial:
                assert nio_client.olm.outbound_group_sessions.get(ROOM) is outbound
                assert session._outbound.member_cache[ROOM] == [USER]
            assert session._metadata[ROOM]["membership"] == "join"
            assert not any(record.kind is RecordKind.LOSS for record in records)
        finally:
            await session.close()
            await nio_client.close()
            await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
async def test_linked_live_profile_updates_preserve_limited_window_recovery(tmp_path):
    calls = []

    async def sync(request):
        raise AssertionError("unexpected sync")

    async def history(request):
        calls.append(dict(request.query))
        return web.json_response({"start": "w1", "end": "w2", "chunk": []})

    async with homeserver(sync, membership=history) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, settings())
        await session._accept_response(window("$old", prev_batch="w1"))
        await settle(session)
        profile = member("$profile", "join")
        profile["content"]["displayname"] = "Updated"
        profile["unsigned"] = {
            "prev_content": {"membership": "join"},
            "replaces_state": "$join",
        }
        avatar = member("$avatar", "join")
        avatar["content"]["avatar_url"] = "mxc://example.org/updated"
        avatar["unsigned"] = {
            "prev_content": {"membership": "join"},
            "replaces_state": "$profile",
        }
        raw = json.loads(window(pos="p2", initial=False, prev_batch="w2", state=[]))
        raw["rooms"][ROOM].update(
            limited=True,
            num_live=3,
            timeline=[profile, avatar, message("$fresh")],
        )
        await session._capture_response(json.dumps(raw).encode())
        session._quiescing = True
        runner = asyncio.create_task(session.run())
        try:
            records = await drain_sync(session)
            await runner
            fresh = next(
                record
                for record in records
                if record.source.get("event_id") == "$fresh"
            )
            assert calls == [{"dir": "f", "from": "w1", "limit": "100", "to": "w2"}]
            assert fresh.provenance is TimelineEventProvenance.LIVE
            assert not any(record.kind is RecordKind.LOSS for record in records)
        finally:
            await session.close()
            await nio_client.close()
            await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["unsubscribe", "restart", "incremental", "join"])
async def test_sliding_polls_cover_pending_local_membership(tmp_path, scenario):
    from .membership_test import OPERATION, leave_room

    requests = asyncio.Queue()
    stop = asyncio.Event()
    original_subscriptions = (
        {ROOM: {"timeline_limit": 20}} if scenario == "unsubscribe" else {}
    )
    config = settings(room_subscriptions=original_subscriptions)

    async def sync(request):
        body = await request.json()
        requests.put_nowait((dict(request.query), body))
        for subscription in body["room_subscriptions"].values():
            if not {"timeline_limit", "required_state"} <= subscription.keys():
                return web.json_response({"errcode": "M_BAD_JSON"}, status=400)
        if request.query.get("pos") == "p2":
            await stop.wait()
        return web.json_response({"pos": "p2", "rooms": {}})

    async with homeserver(sync, membership=empty_json_response) as (url, _):
        session = open_session(tmp_path, config=config)
        session.client.homeserver = url
        runner = None
        try:
            if scenario == "join":
                assert await session.change_membership(
                    operation_id=OPERATION,
                    room_id=ROOM,
                    previous_membership=None,
                    previous_epoch=0,
                    current_membership="join",
                )
            else:
                await session._accept_response(window())
                await settle(session)
                assert await leave_room(session)
            batch = await session.next_batch()
            assert [record.kind for record in batch.records] == [
                RecordKind.ROOM_LIFECYCLE
            ]
            await session.ack(batch)

            if scenario == "unsubscribe":
                await session.update_sliding_subscriptions({})
            if scenario == "restart":
                await session.close()
                await session.client.close()
                session = open_session(tmp_path, config=config)
                session.client.homeserver = url
            if scenario != "join":
                assert ROOM in session._sliding.baselines
            assert not session._read_local_intent().get("observed")

            runner = asyncio.create_task(session.run())
            query, request = await asyncio.wait_for(requests.get(), 5)
            assert query.get("pos") == ("p1" if scenario == "incremental" else None)
            subscription = request["room_subscriptions"][ROOM]
            assert subscription["timeline_limit"] == 0
            assert subscription["required_state"] == [
                ["m.room.member", "$ME"],
                ["m.room.create", ""],
                ["m.room.power_levels", ""],
                ["m.room.encryption", ""],
                ["m.room.history_visibility", ""],
            ]
            assert await drain_sync(session) == []
            assert session._sliding.config.room_subscriptions == {}
            assert config.sliding.room_subscriptions == (
                {ROOM: {"timeline_limit": 20}} if scenario == "unsubscribe" else {}
            )
            if scenario == "join":
                assert session._metadata[ROOM]["membership"] == "join"
                assert not session._read_local_intent().get("observed")
            else:
                assert session._read_local_intent()["observed"] is True
                _, next_request = await asyncio.wait_for(requests.get(), 5)
                assert ROOM not in next_request["room_subscriptions"]
                async with asyncio.timeout(1):
                    await session.wait_for_membership_idle()
                assert ROOM not in session._sliding.baselines
                assert not session._store.database.execute_sql(
                    "SELECT 1 FROM NioDurableCrypto WHERE kind='sliding_room' AND key=?",
                    (ROOM,),
                ).fetchone()
            assert session._sliding.pos == "p2"
        finally:
            stop.set()
            await session.close()
            await session.client.close()
            if runner is not None:
                await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("evidence", "observed", "current"),
    [
        ("top-invite", True, "invite"),
        ("top-ban", True, "ban"),
        ("own-join", True, "join"),
        ("stripped-invite", True, "invite"),
        ("live-leave", True, "leave"),
        ("historical-leave", False, "leave"),
        ("none", False, "leave"),
    ],
)
async def test_sliding_membership_boundary_reconciles_only_explicit_membership(
    tmp_path, evidence, observed, current
):
    from .membership_test import OPERATION

    async def membership_request(request):
        return web.json_response({})

    sync, next_poll, answers = held_polls("pos")
    async with homeserver(sync, membership=membership_request) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, settings())
        runner = None
        try:
            await session._accept_response(window("$old"))
            await settle(session)
            assert await session.change_membership(
                operation_id=OPERATION,
                room_id=ROOM,
                previous_membership="join",
                previous_epoch=0,
                current_membership="leave",
            )
            await session.ack(await session.next_batch())
            raw = json.loads(window(pos="p2", initial=False, state=[]))
            room = raw["rooms"][ROOM]
            room.pop("membership")
            if evidence == "top-invite":
                room["membership"] = "invite"
            elif evidence == "top-ban":
                room["membership"] = "ban"
            elif evidence == "own-join":
                room["required_state"] = [member("$current-join", "join")]
            elif evidence == "stripped-invite":
                room["stripped_state"] = [member("$current-invite", "invite")]
            elif evidence in ("live-leave", "historical-leave"):
                room["timeline"] = [member("$current-leave", "leave")]
                room["num_live"] = int(evidence == "live-leave")
            generation = session._sliding.generation
            runner = asyncio.create_task(session.run())
            answer = await next_poll("p1")
            answer.set_result(web.json_response(raw))
            records = await drain_sync(session)
            assert bool(session._read_local_intent().get("observed")) is observed
            assert session._metadata[ROOM]["membership"] == current
            if current != "join":
                assert session._sliding.pos == "p2"
                assert session._sliding.generation == generation
            if observed and current in ("leave", "ban", "invite"):
                assert ROOM not in session._sliding.baselines
                assert not session._store.database.execute_sql(
                    "SELECT 1 FROM NioDurableCrypto WHERE kind='sliding_room' AND key=?",
                    (ROOM,),
                ).fetchone()
            if current == "leave":
                assert not any(
                    r.kind in (RecordKind.LOSS, RecordKind.ROOM_LIFECYCLE)
                    for r in records
                )
        finally:
            await session.close()
            await nio_client.close()
            if runner is not None:
                await asyncio.gather(runner, return_exceptions=True)
            for answer in answers:
                if not answer.done():
                    answer.set_result(web.json_response({"pos": "p3"}))


@pytest.mark.asyncio
@pytest.mark.parametrize("membership", ["leave", "ban", "invite"])
async def test_sliding_nonjoined_boundary_after_local_join_keeps_position(
    tmp_path, membership
):
    from .membership_test import OPERATION

    async with homeserver(None, membership=empty_json_response) as (url, _):
        session = open_session(tmp_path, config=settings())
        session.client.homeserver = url
        try:
            assert await session.change_membership(
                operation_id=OPERATION,
                room_id=ROOM,
                previous_membership=None,
                previous_epoch=0,
                current_membership="join",
            )
            await session.ack(await session.next_batch())
            generation = session._sliding.generation
            body = {"pos": "p2", "rooms": {ROOM: {"membership": membership}}}
            await session._accept_response(json.dumps(body).encode())
            await settle(session)
            assert session._read_local_intent()["observed"] is True
            assert session._metadata[ROOM]["membership"] == membership
            assert session._sliding.pos == "p2"
            assert session._sliding.generation == generation
        finally:
            await session.close()
            await session.client.close()


@pytest.mark.asyncio
async def test_sliding_rejoin_boundary_requires_new_initial_authorization_state(
    tmp_path,
):
    from .membership_test import OPERATION

    async def membership_request(request):
        return web.json_response({})

    async with homeserver(None, membership=membership_request) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, settings())
        try:
            await session._accept_response(window("$old"))
            await settle(session)
            assert await session.change_membership(
                operation_id=OPERATION,
                room_id=ROOM,
                previous_membership="join",
                previous_epoch=0,
                current_membership="leave",
            )
            await session.ack(await session.next_batch())
            rejoined = json.loads(
                window("$uncertain", pos="p2", initial=False, state=[])
            )
            rejoined["rooms"][ROOM]["required_state"] = [member("$rejoin", "join")]
            await session._accept_response(json.dumps(rejoined).encode())
            await settle(session)
            assert session._sliding.pos is None
            assert ROOM not in session._sliding.baselines
            assert not session._metadata[ROOM]["baseline"]

            partial = json.loads(window("$partial", pos="p3", initial=False, state=[]))
            partial["rooms"][ROOM]["limited"] = True
            await session._accept_response(json.dumps(partial).encode())
            records = await settle(session)
            record = next(
                record
                for record in records
                if record.source.get("event_id") == "$partial"
            )
            assert record.provenance is TimelineEventProvenance.HISTORY
            assert not session._metadata[ROOM]["baseline"]

            fresh = window(
                "$initial-history",
                pos="p4",
                initial=True,
                state=[member("$fresh-join", "join")],
            )
            await session._accept_response(fresh)
            records = await settle(session)
            initial = next(
                record
                for record in records
                if record.source.get("event_id") == "$initial-history"
            )
            assert initial.provenance is TimelineEventProvenance.HISTORY
            assert session._metadata[ROOM]["baseline"]
        finally:
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
async def test_restart_recovers_downtime_without_reapplying_previous_window(tmp_path):
    calls = []

    async def sync(request):
        raise AssertionError("captured input must drain without polling")

    async def history(request):
        calls.append(dict(request.query))
        assert request.query["from"] == "w1"
        assert request.query["to"] == "w2"
        return web.json_response(
            {"start": "w1", "end": "w2", "chunk": [message("$old"), message("$missed")]}
        )

    async with homeserver(sync, membership=history) as (url, _):
        first = open_session(tmp_path, config=settings())
        await first._accept_response(window("$old"))
        assert [
            r.provenance for r in await settle(first) if r.kind is RecordKind.TIMELINE
        ] == [TimelineEventProvenance.HISTORY]
        await first.close()
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, settings())
        await session._capture_response(window("$tail", pos="p2", prev_batch="w2"))
        session._quiescing = True
        runner = asyncio.create_task(session.run())
        try:
            records = await drain_sync(session)
            await runner
            timeline = [r for r in records if r.kind is RecordKind.TIMELINE]
            assert [(r.source["event_id"], r.provenance) for r in timeline] == [
                ("$missed", TimelineEventProvenance.RECOVERED),
                ("$tail", TimelineEventProvenance.RECOVERED),
            ]
            assert not any(r.kind is RecordKind.LOSS for r in records)
            assert len(calls) == 1
            assert session.cursor == "p2"
        finally:
            await session.close()
            await nio_client.close()
            await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
async def test_unknown_room_account_data_survives_restart_by_wire_type(tmp_path):
    session = open_session(tmp_path, config=settings())
    await session._accept_response(
        json.dumps(
            {
                "pos": "p1",
                "extensions": {
                    "account_data": {
                        "rooms": {
                            ROOM: [
                                {
                                    "type": "m.tag",
                                    "content": {
                                        "tags": {"m.favourite": {"order": 0.2}}
                                    },
                                },
                                {"type": "custom.one", "content": {"value": 1}},
                                {"type": "custom.two", "content": {"value": 2}},
                            ]
                        }
                    }
                },
            }
        ).encode()
    )
    await settle(session)
    await session.close()
    reopened = open_session(tmp_path, config=settings())
    try:
        await reopened._accept_response(window())
        records = await settle(reopened)
        assert reopened.client.rooms[ROOM].tags == {"m.favourite": {"order": 0.2}}
        account_data = [r for r in records if r.kind is RecordKind.ROOM_ACCOUNT_DATA]
        assert len(account_data) == 3
        assert {r.source.get("type") for r in account_data} == {
            "m.tag",
            "custom.one",
            "custom.two",
        }
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_membership_deletion_revokes_authorization_and_persists_member_removal(
    tmp_path,
):
    session = open_session(tmp_path, config=settings())
    await session._accept_response(window())
    await settle(session)
    deletion = {"type": "m.room.member", "state_key": USER}
    await session._accept_response(window(pos="p2", initial=False, state=[deletion]))
    records = await settle(session)
    assert any(r.membership and r.membership.current != "join" for r in records)
    await session.close()
    reopened = open_session(tmp_path, config=settings())
    try:
        assert reopened._metadata[ROOM]["membership"] != "join"
        assert (
            ROOM not in reopened.client.rooms
            or USER not in reopened.client.rooms[ROOM].users
        )
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_snapshot_member_deletion_persists_exact_stub(tmp_path):
    from nio.durable.codec import restore_event

    session = open_session(tmp_path, config=settings())
    try:
        await session._accept_response(
            window(
                state=[
                    member("$join", "join"),
                    {"type": "m.room.name", "state_key": ""},
                ]
            )
        )
        records = await settle(session)
        stub = next(r for r in records if r.source.get("type") == "m.room.name")
        assert stub.source == {"type": "m.room.name", "state_key": ""}
        assert restore_event(stub).type == "m.room.name"
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_expired_position_preserves_device_delivery_cursor(tmp_path):
    requests = []
    hold = asyncio.Event()

    async def sync(request):
        requests.append((dict(request.query), await request.json()))
        if len(requests) == 1:
            return web.Response(body=window("$old"))
        if len(requests) == 2:
            return web.json_response(
                {"errcode": "M_UNKNOWN_POS", "error": "payload-secret"}, status=400
            )
        if len(requests) == 3:
            return web.Response(body=window("$old", "$new", pos="p2"))
        await hold.wait()
        return web.Response(body=b"{}")

    async with homeserver(sync) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, settings())
        runner = asyncio.create_task(session.run())
        try:
            await drain_sync(session)
            records = await drain_sync(session)
            assert requests[1][0]["pos"] == "p1"
            assert "pos" not in requests[2][0]
            assert requests[2][1]["extensions"]["to_device"]["since"] == "td1"
            assert [
                (r.source["event_id"], r.provenance)
                for r in records
                if r.kind is RecordKind.TIMELINE
            ] == [("$new", TimelineEventProvenance.RECOVERED)]
        finally:
            hold.set()
            await session.close()
            await nio_client.close()
            await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
async def test_each_sliding_run_polls_with_timeout_zero_until_it_accepts_a_response(
    tmp_path,
):
    sync, next_poll, answers = held_polls("pos", "timeout")
    async with homeserver(sync) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, settings())
        runner = asyncio.create_task(session.run())
        try:
            (await next_poll(None, "0")).set_result(web.Response(body=window("$old")))
            await drain_sync(session)
            (await next_poll("p1", "30000")).set_result(
                web.json_response({"errcode": "M_FORBIDDEN"}, status=403)
            )
            with pytest.raises(HttpError):
                await runner
            # A new run on the same session keeps the connection position.
            runner = asyncio.create_task(session.run())
            await next_poll("p1", "0")
            # Local work takes the source before the first response arrives.
            session._poll.cancel()
            (await next_poll("p1", "0")).set_result(
                web.Response(body=window(pos="p2", initial=False))
            )
            await drain_sync(session)
            await next_poll("p2", "30000")
            # A fresh connection within an accepted run polls with timeout 0 again.
            await session.update_sliding_subscriptions({ROOM: {"timeline_limit": 5}})
            await next_poll(None, "0")
            await session.quiesce()
            await runner
        finally:
            for answer in answers:
                if not answer.done():
                    answer.set_result(web.Response(body=window(pos="p3")))
            await session.close()
            await nio_client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "state",
    [
        [],
        [{"type": "m.room.member", "state_key": USER}],
        [member("$other-tenure", "join")],
    ],
)
async def test_unproven_initial_snapshot_emits_loss_and_keeps_timeline_history(
    tmp_path, state
):
    session = open_session(tmp_path, config=settings())
    try:
        await session._accept_response(window("$old"))
        await settle(session)
        await session._accept_response(
            window("$new", pos="p2", prev_batch="w2", state=state)
        )
        records = await settle(session)
        assert any(r.kind is RecordKind.LOSS for r in records)
        assert [r.provenance for r in records if r.kind is RecordKind.TIMELINE] == [
            TimelineEventProvenance.HISTORY
        ]
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_subscription_replacement_retains_accepted_input_and_removes_sticky_rooms(
    tmp_path,
):
    session = open_session(
        tmp_path,
        config=settings(
            room_subscriptions={"!old:example.org": {"timeline_limit": 10}}
        ),
    )
    try:
        await session._capture_response(window("$accepted"))
        body = session._store.input[0]
        subscriptions = {ROOM: {"timeline_limit": 20}}
        await session.update_sliding_subscriptions(subscriptions)
        subscriptions[ROOM]["timeline_limit"] = 99
        assert session._store.input[0] == body
        records = await settle(session)
        assert any(r.source.get("event_id") == "$accepted" for r in records)
        _, path, body = session._sliding.request(30_000)
        request = json.loads(body)
        assert set(request["room_subscriptions"]) == {ROOM}
        assert request["room_subscriptions"][ROOM]["timeline_limit"] == 20
        assert "pos" not in parse_qs(urlsplit(path).query)
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_malformed_transient_extension_does_not_poison_durable_messages(
    tmp_path, caplog
):
    session = open_session(tmp_path, config=settings())
    try:
        raw = json.loads(window("$durable"))
        raw["extensions"]["typing"] = {"rooms": "payload-secret"}
        await session._accept_response(json.dumps(raw).encode())
        records = await settle(session)
        assert any(r.source.get("event_id") == "$durable" for r in records)
        assert "malformed=1" in caplog.text
        assert "payload-secret" not in caplog.text
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_sliding_overlap_does_not_bypass_the_bounded_history_walk(tmp_path):
    calls = []

    async def sync(request):
        raise AssertionError("unexpected poll")

    async def history(request):
        start = request.query["from"]
        calls.append(start)
        page = {"start": start, "chunk": [message("$tail")] if start == "w1" else []}
        if start == "w1":
            page["end"] = "more"
        return web.json_response(page)

    async with homeserver(sync, membership=history) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, settings())
        await session._accept_response(window("$old"))
        await settle(session)
        await session._capture_response(window("$tail", pos="p2", prev_batch="w2"))
        session._quiescing = True
        runner = asyncio.create_task(session.run())
        try:
            records = await drain_sync(session)
            await runner
            assert calls == ["w1", "more"]
            assert [
                (r.source["event_id"], r.provenance)
                for r in records
                if r.kind is RecordKind.TIMELINE
            ] == [("$tail", TimelineEventProvenance.RECOVERED)]
        finally:
            await session.close()
            await nio_client.close()
            await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
async def test_gap_restart_replays_committed_batch_then_resumes_next_page(tmp_path):
    calls = []

    async def sync(request):
        raise AssertionError("unexpected poll")

    async def history(request):
        start = request.query["from"]
        calls.append(start)
        return web.json_response(
            {
                "start": start,
                "end": "more" if start == "w1" else "w2",
                "chunk": [message("$one" if start == "w1" else "$two")],
            }
        )

    async with homeserver(sync, membership=history) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, settings())
        await session._accept_response(window("$old"))
        await settle(session)
        await session._capture_response(window("$tail", pos="p2", prev_batch="w2"))
        session._quiescing = True
        runner = asyncio.create_task(session.run())
        async with asyncio.timeout(5):
            await session.wait_for_work()
        batch = await session.next_batch()
        assert batch.records[0].source["event_id"] == "$one"
        assert calls == ["w1"]
        await session.close()
        await nio_client.close()
        await asyncio.gather(runner, return_exceptions=True)
        nio_client = client()
        nio_client.homeserver = url
        reopened = open_session(tmp_path, nio_client, settings())
        assert await reopened.next_batch() == batch
        reopened._quiescing = True
        runner = asyncio.create_task(reopened.run())
        try:
            records = await drain_sync(reopened)
            await runner
            assert calls == ["w1", "more"]
            assert [
                (r.source["event_id"], r.provenance)
                for r in records
                if r.kind is RecordKind.TIMELINE
            ] == [
                ("$one", TimelineEventProvenance.RECOVERED),
                ("$two", TimelineEventProvenance.RECOVERED),
                ("$tail", TimelineEventProvenance.RECOVERED),
            ]
            assert reopened._sliding.pos is None
        finally:
            await reopened.close()
            await nio_client.close()
            await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("restart", [False, True])
async def test_history_loss_requests_fresh_initial_before_resuming_live(
    tmp_path, restart
):
    other_room = "!other:example.org"
    initial = json.loads(window("$old"))
    initial["rooms"][other_room] = json.loads(
        window("$other-old", prev_batch="other-w1")
    )["rooms"][ROOM]
    gap = json.loads(
        window("$gap", pos="p2", initial=False, prev_batch="w2", num_live=1)
    )
    gap["rooms"][other_room] = json.loads(
        window("$other-gap", initial=False, prev_batch="other-w2", num_live=1)
    )["rooms"][ROOM]
    for room in gap["rooms"].values():
        room["limited"] = True
    requests = []
    history_starts = []
    fresh_requested = asyncio.Event()
    allow_fresh = asyncio.Event()
    stop = asyncio.Event()

    async def sync(request):
        requests.append((dict(request.query), await request.json()))
        if len(requests) == 1:
            return web.json_response(initial)
        if len(requests) == 2:
            return web.json_response(gap)
        if len(requests) == 3:
            fresh_requested.set()
            await allow_fresh.wait()
            return web.Response(body=window("$fresh", pos="p3", prev_batch="w3"))
        if len(requests) == 4:
            return web.Response(
                body=window("$live", pos="p4", initial=False, state=[], num_live=1)
            )
        await stop.wait()
        return web.Response(body=b"{}")

    async def history(request):
        start = request.query["from"]
        history_starts.append(start)
        if start == "w1":
            return web.json_response(
                {"errcode": "M_FORBIDDEN", "error": "history unavailable"}, status=403
            )
        assert start == "other-w1"
        assert request.query["to"] == "other-w2"
        return web.json_response(
            {
                "start": start,
                "end": "other-w2",
                "chunk": [message("$other-missed")],
            }
        )

    async with homeserver(sync, membership=history) as (url, _):
        nio_client = client()
        nio_client.homeserver = url
        session = open_session(tmp_path, nio_client, settings())
        runner = asyncio.create_task(session.run())
        try:
            await drain_sync(session)
            assert session._metadata[ROOM]["baseline"]
            async with asyncio.timeout(5):
                await session.wait_for_work()
            loss = await session.next_batch()
            assert [(record.kind, record.room_id) for record in loss.records] == [
                (RecordKind.LOSS, ROOM)
            ]
            assert requests[1][0]["pos"] == "p1"
            assert not session._metadata[ROOM]["baseline"]
            if restart:
                await session.close()
                await nio_client.close()
                await asyncio.gather(runner, return_exceptions=True)
                nio_client = client()
                nio_client.homeserver = url
                session = open_session(tmp_path, nio_client, settings())
                assert await session.next_batch() == loss
                runner = asyncio.create_task(session.run())
            records = await drain_sync(session)
            assert history_starts == ["w1", "other-w1"]
            assert [
                (record.source["event_id"], record.provenance)
                for record in records
                if record.kind is RecordKind.TIMELINE
            ] == [
                ("$other-missed", TimelineEventProvenance.RECOVERED),
                ("$gap", TimelineEventProvenance.HISTORY),
                ("$other-gap", TimelineEventProvenance.LIVE),
            ]
            async with asyncio.timeout(5):
                await fresh_requested.wait()
            assert "pos" not in requests[2][0]
            assert requests[2][1]["extensions"]["to_device"]["since"] == "td1"
            assert not session._metadata[ROOM]["baseline"]
            allow_fresh.set()
            records = await drain_sync(session)
            assert [
                record.provenance
                for record in records
                if record.kind is RecordKind.TIMELINE
            ] == [TimelineEventProvenance.HISTORY]
            assert session._metadata[ROOM]["baseline"]
            records = await drain_sync(session)
            assert requests[3][0]["pos"] == "p3"
            assert [
                (record.source["event_id"], record.provenance)
                for record in records
                if record.kind is RecordKind.TIMELINE
            ] == [("$live", TimelineEventProvenance.LIVE)]
        finally:
            allow_fresh.set()
            stop.set()
            await session.close()
            await nio_client.close()
            await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
async def test_lost_window_boundary_cannot_reuse_a_pre_snapshot_recovery_token(
    tmp_path,
):
    session = open_session(tmp_path, config=settings())
    try:
        await session._accept_response(window("$old"))
        await settle(session)
        missing = json.loads(window("$unknown", pos="p2"))
        missing["rooms"][ROOM].pop("prev_batch")
        await session._accept_response(json.dumps(missing).encode())
        assert any(r.kind is RecordKind.LOSS for r in await settle(session))
        await session._accept_response(window("$next", pos="p3", prev_batch="w3"))
        assert session._store.input[1]["phase"] == "prepared"
        records = await settle(session)
        assert any(r.kind is RecordKind.LOSS for r in records)
        assert [r.provenance for r in records if r.kind is RecordKind.TIMELINE] == [
            TimelineEventProvenance.HISTORY
        ]
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_incremental_hero_profile_survives_restart(tmp_path):
    session = open_session(tmp_path, config=settings())
    await session._accept_response(window())
    await settle(session)
    raw = json.loads(window(pos="p2", initial=False, state=[]))
    raw["rooms"][ROOM].update(
        heroes=[{"user_id": "@bob:example.org", "displayname": "Bob"}],
        joined_count=2,
        invited_count=0,
    )
    await session._accept_response(json.dumps(raw).encode())
    await settle(session)
    assert session.client.rooms[ROOM].users["@bob:example.org"].display_name == "Bob"
    await session.close()
    reopened = open_session(tmp_path, config=settings())
    try:
        assert (
            reopened.client.rooms[ROOM].users["@bob:example.org"].display_name == "Bob"
        )
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_decrypted_own_membership_never_proves_or_breaks_tenure(tmp_path):
    """Matrix never encrypts state, so a decrypted own leave in the live timeline is ignored."""
    session = open_session(tmp_path, client(), settings())
    try:
        joined = Event.parse_event(member("$join", "join"))
        forged = Event.parse_event(member("$forged", "leave"))
        forged.decrypted = True
        session._sliding.baselines[ROOM] = {"membership": "$join", "event_ids": []}
        room = SimpleNamespace(
            num_live=1,
            initial=False,
            expanded_timeline=False,
            timeline=[forged],
            required_state=[joined],
            membership=None,
            stripped_state=[],
        )

        assert session._sliding.membership(ROOM, room) == ("$join", True)
        assert session._sliding.boundary_membership(room) == "join"
    finally:
        await session.close()
