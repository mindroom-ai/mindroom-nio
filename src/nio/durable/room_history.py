"""Receive Olm bundles, pair them with local join intents, and import room keys.

Sync capture and accepted invites stage durable work; the sync runner owns
one importer that wakes after those changes commit.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from contextlib import suppress
from functools import partial
from sqlite3 import Error as DatabaseError
from time import time
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import vodozemac

from .._json_copy import decode_event_json
from ..api import Api
from ..crypto import (
    InboundGroupSession,
    Olm,
    OlmDevice,
    decrypt_attachment,
    encrypt_attachment,
    logger,
)
from ..crypto.olm_machine import chunks
from ..exceptions import EncryptionError, LocalProtocolError, RoomRecipientsChangedError
from ..responses import KeysClaimResponse, KeysQueryResponse, UploadResponse
from ..rooms import MatrixInvitedRoom, MatrixRoom
from ._wal import _drain_close, _start_close
from .model import RecordKind, SyncRecord, decode_records, encode_json, encode_records
from .transport import ConnectionRetriesExhausted, HttpError, ResponseTooLarge

if TYPE_CHECKING:
    from ..client.async_client import _HttpBinding
    from .client import DurableSync
    from .crypto import CryptoRequest

INVITE_AGE = 24 * 3600
# Keep bundles for delayed invite acceptance, but not forever for strangers.
BUNDLE_AGE = 30 * INVITE_AGE
CHUNK = 128


def load_keys(body: bytes, bundle: dict, room: str) -> list[InboundGroupSession]:
    file = bundle["file"]
    clear = decrypt_attachment(
        body, file["key"]["k"], file["hashes"]["sha256"], file["iv"]
    )
    root = json.loads(clear)
    if (
        not isinstance(root, dict)
        or not isinstance(root.get("room_keys"), list)
        or not isinstance(root.get("withheld", []), list)
    ):
        raise ValueError("invalid room key bundle")
    keys = []
    for key in root["room_keys"]:
        if (
            not isinstance(key, dict)
            or key.get("room_id") != room
            or key.get("algorithm") != Olm._megolm_algorithm
        ):
            continue
        claimed = key.get("sender_claimed_keys")
        signing = claimed.get("ed25519", "") if isinstance(claimed, dict) else ""
        session_key, sender_key, session_id = (
            key.get(field, "") for field in ("session_key", "sender_key", "session_id")
        )
        if not all(
            isinstance(value, str) and value.isascii() and value
            for value in (session_key, signing, sender_key, session_id)
        ):
            continue
        try:
            session = InboundGroupSession.import_session(
                session_key,
                signing,
                sender_key,
                room,
                [bundle["sender_key"]],
                shared_history=True,
                shared_by=bundle["sender"],
            )
        except vodozemac.SessionKeyDecodeException:
            continue
        if session.id == session_id:
            keys.append(session)
    logger.debug("Room history bundle withheld %d keys", len(root.get("withheld", [])))
    return keys


def make_bundle(sessions: list[InboundGroupSession], device_id: str) -> dict:
    """Snapshot marked sessions without touching their ratchets from a worker."""
    keys, withheld = [], []
    for session in sessions:
        entry = {
            "algorithm": Olm._megolm_algorithm,
            "room_id": session.room_id,
            "session_id": session.id,
            "sender_key": session.sender_key,
        }
        if session.shared_history:
            keys.append(
                {
                    **entry,
                    "session_key": session.export_session(session.first_known_index),
                    "sender_claimed_keys": {"ed25519": session.ed25519},
                }
            )
        else:
            withheld.append(
                {**entry, "device_id": device_id, "code": "m.history_not_shared"}
            )
    return {"room_keys": keys, "withheld": withheld}


class History:
    """Own the durable bundle inbox and its single background importer."""

    def __init__(self, session: DurableSync):
        self.session = session
        self.db = session._store.database
        self.invites = self.load("history_invite")
        self.bundles = self.load("history_bundle")
        self.pending = {
            record.room_id: seq
            for seq, body in self.db.execute_sql(
                """SELECT sequence,records FROM NioDurableBatch WHERE records LIKE '%"kind":"room_history"%' ORDER BY sequence"""
            )
            for record in decode_records(body)
            if record.kind == RecordKind.ROOM_HISTORY
        }
        self.retry: dict[str, tuple[int, float]] = {}
        self.wake = asyncio.Event()
        session._crypto.olm.on_key_bundle = self.receive

    def load(self, kind: str) -> dict[str, dict]:
        return {
            key: json.loads(body)
            for key, body in self.db.execute_sql(
                "SELECT key,body FROM NioDurableCrypto WHERE kind=?", (kind,)
            )
        }

    def write(self, kind: str, key: str, value: dict | None) -> None:
        if value is None:
            self.db.execute_sql(
                "DELETE FROM NioDurableCrypto WHERE kind=? AND key=?", (kind, key)
            )
        else:
            self.db.execute_sql(
                "INSERT OR REPLACE INTO NioDurableCrypto(kind,key,body) VALUES(?,?,?)",
                (kind, key, encode_json(value)),
            )

    def receive(
        self, room: str, sender: str, sender_key: str, device: dict, file: dict
    ) -> None:
        """Keep the newest authenticated notice for this room and sender."""
        key = encode_json([room, sender])
        old = self.bundles.get(key)
        self.retry.pop(key, None)
        bundle = {
            "received_at": time(),
            "sender": sender,
            "sender_key": sender_key,
            "device": device,
            "file": file,
            "saved": bool(old and old.get("saved")),
        }
        self.write("history_bundle", key, bundle)
        self.bundles[key] = bundle

    def accept(self, room: str, sender: str, *, direct: bool = False) -> None:
        """Record an invite this client accepted, in the membership transaction."""
        invite = {"sender": sender, "accepted_at": time(), "direct": direct}
        self.write("history_invite", room, invite)
        self.invites[room] = invite

    def leave(self, room: str) -> None:
        if self.invites.pop(room, None) is not None:
            self.write("history_invite", room, None)

    def transaction(self, phase: str = "history"):
        return self.session._store.async_transaction(
            phase=phase, on_body_error=self.session._poison
        )

    async def accept_direct(
        self, invite: MatrixInvitedRoom, sender: str, previous: dict | None
    ) -> None:
        room = invite.room_id
        async with self.transaction():
            membership = self.session._metadata.get(room, {}).get("membership")
            # Sync may confirm the join before the HTTP reply. An invite still
            # showing in sync must be the same one this request accepted.
            if (
                self.invites.get(room) is not previous
                or not (
                    membership == "join"
                    or (
                        membership == "invite"
                        and invite.inviter == sender
                        and self.session.client.invited_rooms.get(room) is invite
                    )
                )
            ):
                return
            self.accept(room, sender, direct=True)
        self.wake.set()
        self.session._changed.set()

    def due(self, room: str) -> tuple[str, dict] | None:
        """Return a matching recent accepted invite and bundle, without disk I/O."""
        invite = self.invites.get(room)
        membership = self.session._metadata.get(room, {}).get("membership")
        if (
            not invite
            or time() - invite["accepted_at"] >= INVITE_AGE
            or not (
                membership == "join" or (membership == "invite" and invite["direct"])
            )
        ):
            return None
        key = encode_json([room, invite["sender"]])
        if (bundle := self.bundles.get(key)) and time() - bundle[
            "received_at"
        ] < BUNDLE_AGE:
            return key, bundle
        return None

    def expired(self, now: float) -> Iterator[tuple[str, dict[str, dict], str, dict]]:
        for kind, entries, timestamp, age in (
            ("history_invite", self.invites, "accepted_at", INVITE_AGE),
            ("history_bundle", self.bundles, "received_at", BUNDLE_AGE),
        ):
            for key, value in entries.items():
                if now - value[timestamp] >= age:
                    yield kind, entries, key, value

    async def run(self) -> None:
        """Process due bundles serially, sleeping when idle or backing off."""
        session = self.session
        while not session.closing:
            await session._make_durable()
            self.wake.clear()
            now = time()
            expired = list(self.expired(now))
            if expired:
                async with self.transaction():
                    for kind, entries, key, value in expired:
                        if entries.get(key) is value:
                            self.write(kind, key, None)
                            del entries[key]
                            if kind == "history_bundle":
                                self.retry.pop(key, None)
            delays = []
            for room in list(self.invites):
                if due := self.due(room):
                    key, bundle = due
                    attempt, deadline = self.retry.get(key, (0, 0))
                    if deadline <= now:
                        await self.import_bundle(room, key, bundle, attempt)
                        break
                    delays.append(deadline - now)
            else:
                with suppress(TimeoutError):
                    async with asyncio.timeout(min(delays, default=None)):
                        await self.wake.wait()

    async def query_devices(self, user: str) -> KeysQueryResponse:
        """Read fresh device keys without retaining an HTTP request."""
        method, path, data = Api.keys_query("", {user})
        response = await self.session._transport.request(method, path, data)
        try:
            payload = decode_event_json(response)
            if not isinstance(payload, dict):
                raise ValueError("expected a keys query object")
            query = KeysQueryResponse.from_dict(payload, {user})
        except Exception as error:
            # No usable key query answer; leave the bundle eligible for retry.
            raise ConnectionRetriesExhausted from error
        if not isinstance(query, KeysQueryResponse) or not isinstance(
            query.device_keys.get(user), dict
        ):
            raise ConnectionRetriesExhausted
        return query

    async def fetch(self, room: str, bundle: dict) -> list[InboundGroupSession]:
        """Check the inviter against current keys before fetching the attachment."""
        session = self.session
        user, stored = bundle["sender"], bundle["device"]
        query = await self.query_devices(user)
        device_id = stored["device_id"]
        known = session._crypto.olm.device_store[user].get(device_id)
        queried = query.device_keys[user].get(device_id, {})
        candidates = [stored]
        if all(
            queried.get("keys", {}).get(f"{alg}:{device_id}")
            == stored["keys"][f"{alg}:{device_id}"]
            for alg in ("ed25519", "curve25519")
        ):
            candidates.append(queried)
        if (known and known.blacklisted) or not any(
            Olm.is_cross_signed_device(
                user, device, query.master_keys, query.self_signing_keys
            )
            for device in candidates
        ):
            raise EncryptionError("bundle sender is not cross-signed")
        uri = urlsplit(bundle["file"]["url"])
        method, path = Api.download(uri.netloc, uri.path[1:])
        body = await session._transport.request(
            method, path, max_bytes=64 * 1024 * 1024
        )
        return await asyncio.to_thread(load_keys, body, bundle, room)

    async def import_bundle(
        self, room: str, key: str, bundle: dict, attempt: int
    ) -> None:
        session = self.session
        invite = self.invites.get(room)
        keys: list[InboundGroupSession] | None
        try:
            async with asyncio.timeout(60):
                keys = await self.fetch(room, bundle)
        except DatabaseError:
            raise
        except HttpError as error:
            keys = None if error.status in (408, 429) or error.status >= 500 else []
            if keys is not None:
                logger.warning("Could not download room history: %s", error)
        except ResponseTooLarge:
            logger.warning("Room history bundle exceeds the size limit for %s", room)
            keys = []
        except (TimeoutError, LocalProtocolError):
            keys = None
        except Exception:
            logger.warning(
                "Ignoring invalid room history bundle for %s", room, exc_info=True
            )
            keys = []
        if keys is None:
            if self.bundles.get(key) is bundle:
                self.retry[key] = (
                    attempt + 1,
                    time() + min(2 ** min(attempt, 9), 300),
                )
            session._changed.set()
            return
        saved = bundle.get("saved", False)
        for chunk in chunks(keys, CHUNK):
            async with self.transaction("history_keys"):
                if self.invites.get(room) is not invite or not self.due(room):
                    break
                for inbound in chunk:
                    saved |= (
                        session._crypto.olm.merge_inbound_group_session(inbound)
                        is not None
                    )
                current = self.bundles.get(key)
                if saved and current is not None and not current.get("saved"):
                    current["saved"] = True
                    self.write("history_bundle", key, current)
            await asyncio.sleep(0)
        records = (
            SyncRecord(RecordKind.ROOM_HISTORY, room, {"sender": bundle["sender"]}),
        )
        encoded = encode_records(records) if saved else None
        if encoded is not None:
            size = len(encoded.encode())
            while True:
                await session._make_durable()
                # A tiny limit must still allow one control record to make progress.
                pending = session._store.pending_bytes
                if not pending or pending + size <= session.config.max_pending_bytes:
                    break
                session._changed.clear()
                await session._changed.wait()
        async with self.transaction():
            if (
                self.bundles.get(key) is bundle
                and self.invites.get(room) is invite
                and self.due(room)
            ):
                self.write("history_bundle", key, None)
                del self.bundles[key]
            if encoded is not None:
                self.pending[room] = session._store.publish(
                    records, encoded_records=encoded
                ).sequence
        self.retry.pop(key, None)
        session._changed.set()

    def choose_invite_devices(
        self, user_id: str, query: KeysQueryResponse
    ) -> dict[str, OlmDevice]:
        """Select active devices whose stored keys match the fresh signed answer."""
        olm = self.session._crypto.olm
        devices = {}
        for device in olm.device_store.active_user_devices(user_id):
            raw = query.device_keys.get(user_id, {}).get(device.id)
            if (
                not device.blacklisted
                and (user_id, device.id) != (olm.user_id, olm.device_id)
                and raw
                and raw["device_id"] == device.id
                and raw["keys"].get(f"curve25519:{device.id}") == device.curve25519
                and raw["keys"].get(f"ed25519:{device.id}") == device.ed25519
                and olm.is_cross_signed_device(
                    user_id, raw, query.master_keys, query.self_signing_keys
                )
            ):
                devices[device.id] = device
        return devices

    async def upload_invite_bundle(
        self, bundle: dict, http_binding: _HttpBinding
    ) -> dict:
        """Encrypt and upload without holding the lock for Olm work."""
        client = self.session.client
        encrypted, file = await asyncio.to_thread(
            lambda: encrypt_attachment(encode_json(bundle).encode())
        )
        http_binding.check(client)
        upload, _ = await client.upload(lambda *_: encrypted, filesize=len(encrypted))
        if not isinstance(upload, UploadResponse):
            raise LocalProtocolError("room history upload failed")
        file["url"] = upload.content_uri
        return file

    async def send_invite_bundle(
        self,
        room: MatrixRoom,
        user_id: str,
        devices: list[OlmDevice],
        file: dict,
        sender_keys: dict,
        http_binding: _HttpBinding,
        attempted: set[str],
    ) -> None:
        """Under the crypto lock, claim once and retain each encrypted request."""
        client = self.session.client
        outbound = self.session._outbound
        olm = outbound.crypto.olm
        room_id = room.room_id
        missing = [
            device.id
            for device in devices
            if not olm.session_store.get(device.curve25519)
        ]
        if missing:
            http_binding.check(client)
            body = await self.session._transport.request(
                *Api.keys_claim("", {user_id: missing})
            )
            claimed = KeysClaimResponse.from_dict(decode_event_json(body))
            if not isinstance(claimed, KeysClaimResponse):
                raise LocalProtocolError("invalid invitee keys claim response")
            async with outbound.async_transaction():
                client._handle_olm_response(claimed)
                outbound.crypto.capture()

        def check_recipients(chunk: list[OlmDevice]) -> None:
            if (
                client.rooms.get(room_id) is not room
                or not room.encrypted
                or not client._room_shares_history(room_id)
                or any(
                    device.deleted
                    or device.blacklisted
                    or olm.device_store[user_id].get(device.id) is not device
                    for device in chunk
                )
            ):
                raise RoomRecipientsChangedError("room history recipients changed")

        async def discard_bundle(request: CryptoRequest) -> None:
            async with outbound.async_transaction():
                outbound.crypto.discard_unsent_to_device(request)
                outbound.clear_unsent_check()

        for chunk in chunks(devices, olm._maxToDeviceMessagesPerRequest):
            check_recipients(chunk)
            request = None
            try:
                async with outbound.async_transaction():
                    messages = {}
                    for device in chunk:
                        if olm_session := olm.session_store.get(device.curve25519):
                            messages[device.id] = olm._olm_encrypt(
                                olm_session,
                                device,
                                "m.room_key_bundle",
                                {"room_id": room_id, "file": file},
                                sender_device_keys=sender_keys,
                            )
                    if not messages:
                        continue
                    request = outbound.crypto.enqueue_to_device(
                        "m.room.encrypted", {"messages": {user_id: messages}}
                    )
                    outbound._unsent_check = (request, partial(check_recipients, chunk))
                await outbound._revalidate_unsent(request, reraise=True)
                attempted.update(messages)
                await outbound._send(request, http_binding=http_binding)
            finally:
                if (
                    request is not None
                    and (pending := outbound.crypto._pending())
                    and pending[0] == request
                ):
                    # Keep the crypto lock until the failed attempt is durably discarded.
                    await _drain_close(_start_close(discard_bundle(request)))

    async def share(self, room_id: str, user_id: str, attempted: set[str]) -> None:
        """Try one invite-time share, recording devices whose send was attempted."""
        client = self.session.client
        outbound = self.session._outbound
        olm = outbound.crypto.olm
        room = client.rooms.get(room_id)
        if not room or not room.encrypted or not client._room_shares_history(room_id):
            logger.debug("Not sharing room history: room state does not allow it")
            return
        http_binding = client._http_binding()
        try:
            async with asyncio.timeout(60):
                identity = client.cross_signing_identity
                if (
                    not identity
                    or not identity.uploaded
                    or olm.device_id not in identity.signed_devices
                ):
                    logger.debug(
                        "Not sharing room history: local device is not cross-signed"
                    )
                    return
                if not any(olm.inbound_group_store[room_id].values()):
                    return
                async with outbound._locked():
                    http_binding.check(client)
                    query = await self.query_devices(user_id)
                    async with outbound.async_transaction():
                        client._handle_olm_response(query)
                        outbound.crypto.capture()
                    original = self.choose_invite_devices(user_id, query)
                if not original:
                    logger.debug(
                        "Not sharing room history: no eligible recipient device"
                    )
                    return
                sessions = [
                    session
                    for by_id in olm.inbound_group_store[room_id].values()
                    for session in by_id.values()
                ]
                file = await self.upload_invite_bundle(
                    make_bundle(sessions, olm.device_id), http_binding
                )
                async with outbound._locked():
                    http_binding.check(client)
                    await outbound._finish_pending(http_binding)
                    devices = [
                        device
                        for device_id, device in self.choose_invite_devices(
                            user_id, query
                        ).items()
                        if original.get(device_id) is device
                    ]
                    if not devices:
                        return
                    sender_keys = client._own_device_keys_payload()
                    own_signature = olm.sign_json(sender_keys)
                    sender_keys = identity.signed_device_payload(sender_keys)
                    sender_keys["signatures"][olm.user_id][
                        f"ed25519:{olm.device_id}"
                    ] = own_signature
                    await self.send_invite_bundle(
                        room,
                        user_id,
                        devices,
                        file,
                        sender_keys,
                        http_binding,
                        attempted,
                    )
        except DatabaseError:
            raise
        except Exception as error:
            logger.warning("Could not share room history for %s: %s", room_id, error)
