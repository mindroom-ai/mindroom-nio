"""Unexpected event content must not interrupt the rest of a durable response."""

import json
from dataclasses import replace

import pytest
from aiohttp import web
from unpaddedbase64 import encode_base64

from nio import BadEvent, OlmEvent, RoomMemberEvent
from nio._json_copy import decode_event_json
from nio.api import Api
from nio.crypto import OlmAccount
from nio.durable import DurableSyncConfig
from nio.durable.codec import restore_event
from nio.durable.model import RecordKind

from .client_test import ROOM, USER, open_session, response
from .recovery_test import baseline, limited, member, message
from .runner_test import homeserver
from .sliding_test import settings, window

NESTED_VALUE = "[" * 600 + json.dumps('[]{}"') + "]" * 600


def encrypted_payload(session, variation):
    peer = OlmAccount()
    own = session.client.olm.account
    own.generate_one_time_keys(1)
    key = next(iter(own.one_time_keys["curve25519"].values()))
    outbound = peer.create_outbound_session(own.identity_keys["curve25519"], key)
    payload = {
        "sender": "@bob:example.org",
        "sender_device": "BOB",
        "recipient": USER,
        "keys": {"ed25519": peer.identity_keys["ed25519"]},
        "recipient_keys": {"ed25519": own.identity_keys["ed25519"]},
        "type": "m.room_key",
        "content": {
            "algorithm": "m.megolm.v1.aes-sha2",
            "room_id": ROOM,
            "session_id": "session",
            "session_key": "invalid",
        },
    }
    if variation == "recipient-keys":
        payload["recipient_keys"] = {}
    ciphertext = outbound.encrypt(Api.to_json(payload).encode())
    kind, body = ciphertext.to_parts()
    return {
        "algorithm": "m.olm.v1.curve25519-aes-sha2",
        "sender_key": (
            "invalid" if variation == "sender-key" else peer.identity_keys["curve25519"]
        ),
        "ciphertext": {
            own.identity_keys["curve25519"]: {"type": kind, "body": encode_base64(body)}
        },
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("sliding", [False, True], ids=["classic", "sliding"])
@pytest.mark.parametrize(
    "kind,content",
    [
        ("org.example.notice", {}),
        ("m.room.encrypted", {"algorithm": "org.example.algorithm", "sender_key": "k"}),
        ("olm", None),
        ("olm", {"type": 0}),
        ("olm", {"body": "AQ"}),
        ("olm", {"type": 7, "body": "AQ"}),
        ("olm", {"type": 0, "body": None}),
        ("olm", {"type": 0, "body": "!"}),
        ("olm", {"type": 1, "body": "AQ"}),
        ("m.key.verification.mac", {"transaction_id": [], "mac": {}, "keys": ""}),
        ("m.key.verification.mac", {"transaction_id": {}, "mac": {}, "keys": ""}),
        ("megolm", {"sender_key": ""}),
        ("megolm", {"session_id": ""}),
        ("olm-clear", "recipient-keys"),
        ("olm-clear", "session-key"),
        ("olm-clear", "sender-key"),
        (
            "json",
            {
                "lone": "\ud800",
                "pair": "😀",
                "literal": r"\ud800",
                "overflow": float("inf"),
            },
        ),
        ("timeline", {"content": None}),
        ("m.sticker", None),
        ("account-data", {"value": "__deep_value__"}),
        (
            "m.tag",
            {
                "tags": {
                    "m.favourite": {"order": 0.5, "org.example.extra": "__deep_value__"}
                }
            },
        ),
        ("json-limit", {"value": "__large_integer__"}),
        ("json-limit", {"value": "__deep_value__", "int": "__large_integer__"}),
        ("oversized-to-device", {"value": "x" * 3000}),
    ],
)
async def test_durable_sync_keeps_well_formed_siblings(
    tmp_path, sliding, kind, content
):
    config = settings() if sliding else DurableSyncConfig()
    if kind == "oversized-to-device":
        config = replace(config, max_batch_bytes=1024)
    session = open_session(tmp_path, config=config)
    body = json.loads(window("$message-0") if sliding else response())
    if sliding:
        timeline = body["rooms"][ROOM]["timeline"]
        to_device = body["extensions"]["to_device"]["events"]
    else:
        timeline = body["rooms"]["join"][ROOM]["timeline"]["events"]
        to_device = body["to_device"] = {"events": []}
        to_device = to_device["events"]

    undecryptable_olm = kind == "olm" or (
        kind == "olm-clear" and content in ("sender-key", "recipient-keys")
    )
    special_kind = kind
    if kind == "timeline":
        timeline.insert(0, message("$other") | content)
    elif kind == "m.sticker":
        sticker = message("$other") | {"type": kind}
        del sticker["content"]
        timeline.insert(0, sticker)
    elif kind in ("account-data", "m.tag"):
        events = [{"type": kind, "content": content}]
        if kind == "m.tag":
            if sliding:
                body["extensions"]["account_data"] = {"rooms": {ROOM: events}}
            else:
                body["rooms"]["join"][ROOM]["account_data"] = {"events": events}
        elif sliding:
            body["extensions"]["account_data"] = {"global": events}
        else:
            body["account_data"] = {"events": events}
    elif kind == "megolm":
        timeline.insert(
            0,
            message("$other")
            | {
                "type": "m.room.encrypted",
                "content": {
                    "algorithm": "m.megolm.v1.aes-sha2",
                    "sender_key": "k",
                    "session_id": "s",
                    "ciphertext": "message",
                    "device_id": "BOB",
                }
                | content,
            },
        )
    else:
        if kind == "olm":
            own_key = session.client.olm.account.identity_keys["curve25519"]
            kind, content = "m.room.encrypted", {
                "algorithm": "m.olm.v1.curve25519-aes-sha2",
                "sender_key": "k",
                "ciphertext": {own_key: content},
            }
        elif kind == "olm-clear":
            kind, content = "m.room.encrypted", encrypted_payload(session, content)
        to_device.append(
            {"type": kind, "sender": "@bob:example.org", "content": content}
        )
    good = {
        "type": "org.example.notice",
        "sender": "@bob:example.org",
        "content": {"ok": True},
    }
    to_device.append(good)
    try:
        wire = json.dumps(body).encode().replace(b"Infinity", b"1e999")
        wire = wire.replace(b'"__large_integer__"', b"9" * 5000).replace(
            b'"__deep_value__"',
            NESTED_VALUE.encode(),
        )
        await session._accept_response(wire)
        assert not session.poisoned
    finally:
        await session.close()

    reopened = open_session(tmp_path, config=config)
    try:
        assert reopened.cursor == ("p1" if sliding else "s1")
        records = []
        while batch := await reopened.next_batch():
            records.extend(batch.records)
            await reopened.ack(batch)
        assert any(
            record.kind == RecordKind.TIMELINE
            and record.source["event_id"] == "$message-0"
            for record in records
        )
        assert any(
            record.kind == RecordKind.TO_DEVICE and record.source == good
            for record in records
        )
        if undecryptable_olm:
            [envelope] = [
                r for r in records if r.source.get("type") == "m.room.encrypted"
            ]
            assert envelope.kind == RecordKind.TO_DEVICE
            assert isinstance(restore_event(envelope), OlmEvent)
        if special_kind == "json":
            [odd] = [
                r.source["content"] for r in records if r.source.get("type") == "json"
            ]
            assert odd == {
                "lone": "�",
                "pair": "😀",
                "literal": r"\ud800",
                "overflow": None,
            }
        if special_kind == "m.sticker":
            [record] = [r for r in records if r.source.get("type") == special_kind]
            assert isinstance(restore_event(record), BadEvent)
        if special_kind == "m.tag":
            [record] = [r for r in records if r.source.get("type") == special_kind]
            assert record.kind == RecordKind.ROOM_ACCOUNT_DATA
            for tags in (restore_event(record).tags, reopened.client.rooms[ROOM].tags):
                assert (
                    json.dumps(tags["m.favourite"]["org.example.extra"]) == NESTED_VALUE
                )
        if special_kind in ("json-limit", "account-data"):
            [record] = [r for r in records if r.source.get("type") == special_kind]
            if special_kind == "account-data":
                assert record.kind == RecordKind.GLOBAL_ACCOUNT_DATA
                value = restore_event(record).content["value"]
            else:
                value = record.source["content"]["value"]
            if "__deep_value__" in content.values():
                assert json.dumps(value) == NESTED_VALUE
            else:
                assert value is None
            if "int" in content:
                assert record.source["content"]["int"] is None
        if special_kind == "oversized-to-device":
            assert not any(r.source.get("type") == special_kind for r in records)
        assert not reopened.poisoned
    finally:
        await reopened.close()


def test_decode_recovers_from_recursion_limit():
    # Exceed both the Python recursion limit and newer JSON decoder limits.
    body = b'{"value":' + b"[" * 100_000 + b"0" + b"]" * 100_000 + b',"next":1}'
    with pytest.raises(RecursionError):
        json.loads(body)
    decoded = decode_event_json(body)
    assert decoded["next"] == 1
    value = decoded["value"]
    while isinstance(value, list):
        [value] = value
    assert value is None


@pytest.mark.asyncio
@pytest.mark.parametrize("sliding", [False, True], ids=["classic", "sliding"])
@pytest.mark.parametrize(
    "membership", ["join", "invite", "leave", "ban", "redacted-leave"]
)
async def test_durable_membership_ignores_ancillary_fields(
    tmp_path, sliding, membership
):
    config = settings() if sliding else None
    session = open_session(tmp_path, config=config)
    user = "@old:example.org" if not sliding else "@other:example.org"
    event = member("$changed", membership.removeprefix("redacted-"), user)
    event.update(
        origin_server_ts=-1,
        unsigned={"prev_content": {"membership": "join", "displayname": 1}},
    )
    event["content"].update(reason=[], avatar_url={}, displayname=2)
    if membership == "redacted-leave":
        event["unsigned"]["redacted_because"] = {}
    parsed = RoomMemberEvent.from_dict(event)
    assert isinstance(parsed, RoomMemberEvent)
    assert parsed.prev_content == {"membership": "join"}
    assert parsed.server_timestamp == 0
    if membership == "invite":
        event["state_key"] = USER
        event.pop("event_id")
        event.pop("origin_server_ts")
        body = (
            {
                "pos": "p1",
                "rooms": {ROOM: {"membership": "invite", "stripped_state": [event]}},
            }
            if sliding
            else {
                "next_batch": "s1",
                "rooms": {"invite": {ROOM: {"invite_state": {"events": [event]}}}},
            }
        )
    elif sliding:
        before = window(state=[member("$join", "join"), member("$other", "join", user)])
        body = json.loads(window("$message-0", pos="p2", initial=False, state=[event]))
    else:
        body = json.loads(response(token="s2"))
        body["rooms"]["join"][ROOM]["state"]["events"].append(event)
    try:
        if membership != "invite":
            if sliding:
                await session._accept_response(before)
                while batch := await session.next_batch():
                    await session.ack(batch)
                with session._store.transaction():
                    session._store.finish_input()
            else:
                await baseline(session)
            assert user in session.client.rooms[ROOM].users
        await session._accept_response(json.dumps(body).encode())
        if membership == "invite":
            assert session.client.invited_rooms[ROOM].users[USER].invited
        elif membership == "join":
            assert session.client.rooms[ROOM].users[user].display_name == "Alice"
        else:
            assert user not in session.client.rooms[ROOM].users
    finally:
        await session.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("sliding", [False, True])
@pytest.mark.parametrize("redacted", [False, True])
async def test_encryption_state_fails_closed(tmp_path, sliding, redacted):
    config = settings() if sliding else None
    event = message("$encryption") | {
        "type": "m.room.encryption",
        "state_key": "",
        "content": [],
    }
    if redacted:
        event.update(content={}, unsigned={"redacted_because": {}})
    if sliding:
        body = json.loads(window(state=[member("$join", "join"), event]))
    else:
        body = json.loads(response())
        body["rooms"]["join"][ROOM]["state"]["events"].append(event)
    session = open_session(tmp_path, config=config)
    try:
        await session._accept_response(json.dumps(body).encode())
    finally:
        await session.close()
    reopened = open_session(tmp_path, config=config)
    try:
        assert reopened.client.rooms[ROOM].encrypted
        assert ROOM in reopened.client.encrypted_rooms
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_recovery_keeps_bad_event_and_delivers_other_messages(tmp_path):
    async def history(request):
        page = {
            "start": request.query["from"],
            "end": "tail",
            "chunk": [
                message("$bad") | {"content": {"msgtype": "m.text", "body": []}},
                message("$normal")
                | {"content": {"msgtype": "m.text", "body": "x\ud800"}},
            ],
        }
        return web.json_response(page)

    async with homeserver(history, membership=history) as (url, _):
        session = open_session(tmp_path)
        session.client.homeserver = url
        try:
            await baseline(session)
            await session._capture_response(limited())
            await session._recovery.advance()
            batch = await session.next_batch()
            assert [r.source["event_id"] for r in batch.records] == ["$bad", "$normal"]
            assert isinstance(restore_event(batch.records[0]), BadEvent)
            assert restore_event(batch.records[1]).body == "x�"
        finally:
            await session.close()
            await session.client.close()
