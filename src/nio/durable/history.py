"""Durable acceptance and transfer of Matrix encrypted room history."""

from __future__ import annotations

import asyncio
import json
from contextlib import suppress
from time import time
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit
from uuid import uuid4

import vodozemac

from ..api import Api
from ..crypto import InboundGroupSession, Olm, decrypt_attachment, logger
from ..exceptions import EncryptionError
from ..responses import KeysQueryResponse
from .model import RecordKind, SyncRecord, decode_records, encode_json
from .transport import ConnectionRetriesExhausted, HttpError, ResponseTooLarge

if TYPE_CHECKING:
    from .client import DurableSync

DAY = 24 * 3600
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
            or key.get("algorithm") != "m.megolm.v1.aes-sha2"
        ):
            continue
        claimed = key.get("sender_claimed_keys")
        signing = claimed.get("ed25519") if isinstance(claimed, dict) else None
        values: list[Any] = [
            key.get(field) for field in ("session_key", "sender_key", "session_id")
        ] + [signing]
        if not all(
            isinstance(value, str) and value.isascii() and value for value in values
        ):
            continue
        try:
            session = InboundGroupSession.import_session(
                values[0],
                values[3],
                values[1],
                room,
                [bundle["curve"]],
                shared_history=True,
                shared_by=bundle["sender"],
            )
        except vodozemac.SessionKeyDecodeException:
            continue
        if session.id == values[2]:
            keys.append(session)
    logger.debug("Room history bundle withheld %d keys", len(root.get("withheld", [])))
    return keys


class History:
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
        self.task: asyncio.Task[None] | None = None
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
        self, room: str, sender: str, curve: str, device: dict, file: dict
    ) -> None:
        key = encode_json([room, sender])
        if old := self.bundles.get(key):
            self.retry.pop(old["id"], None)
        bundle = {
            "id": uuid4().hex,
            "at": time(),
            "sender": sender,
            "curve": curve,
            "device": device,
            "file": file,
        }
        self.write("history_bundle", key, bundle)
        self.bundles[key] = bundle

    def accept(self, room: str, sender: str, *, direct: bool = False) -> None:
        invite = {"sender": sender, "at": time(), "direct": direct}
        self.write("history_invite", room, invite)
        self.invites[room] = invite

    def leave(self, room: str) -> None:
        if self.invites.pop(room, None) is not None:
            self.write("history_invite", room, None)

    async def accept_direct(self, room: str, sender: str) -> None:
        async with self.session._store.async_transaction(
            phase="history", on_body_error=self.session._poison
        ):
            self.accept(room, sender, direct=True)
        self.kick()
        self.session._changed.set()

    def due(self, room: str) -> tuple[str, dict] | None:
        invite = self.invites.get(room)
        membership = self.session._metadata.get(room, {}).get("membership")
        if (
            not invite
            or time() - invite["at"] >= DAY
            or not (
                membership == "join" or (membership == "invite" and invite["direct"])
            )
        ):
            return None
        key = encode_json([room, invite["sender"]])
        if (bundle := self.bundles.get(key)) and time() - bundle["at"] < DAY:
            return key, bundle
        return None

    def kick(self) -> None:
        if self.session._running is not None and not self.session.closing:
            self.wake.set()
            if self.task is None and (self.bundles or self.invites):
                self.task = asyncio.create_task(self.run())

    async def run(self) -> None:
        session = self.session
        try:
            while True:
                await session._make_durable()
                now = time()
                expired = [
                    (kind, entries, key)
                    for kind, entries in (
                        ("history_invite", self.invites),
                        ("history_bundle", self.bundles),
                    )
                    for key, value in entries.items()
                    if now - value["at"] >= DAY
                ]
                if expired:
                    async with session._store.async_transaction(
                        phase="history", on_body_error=session._poison
                    ):
                        for kind, entries, key in expired:
                            value = entries.get(key)
                            if value and now - value["at"] >= DAY:
                                self.write(kind, key, None)
                                del entries[key]
                                self.retry.pop(value.get("id", ""), None)
                delays = []
                for room in list(self.invites):
                    if due := self.due(room):
                        attempt, deadline = self.retry.get(due[1]["id"], (0, 0))
                        if deadline <= now:
                            await self.import_bundle(room, *due, attempt)
                            break
                        delays.append(deadline - now)
                else:
                    if not delays:
                        return
                    self.wake.clear()
                    with suppress(TimeoutError):
                        await asyncio.wait_for(self.wake.wait(), min(delays))
        finally:
            self.task = None

    async def fetch(self, room: str, bundle: dict) -> list[InboundGroupSession]:
        session = self.session
        user, stored = bundle["sender"], bundle["device"]
        method, path, data = Api.keys_query("", {user})
        query = KeysQueryResponse.from_dict(
            json.loads(await session._transport.request(method, path, data)), {user}
        )
        if not isinstance(query, KeysQueryResponse) or user not in query.device_keys:
            raise ConnectionRetriesExhausted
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
        try:
            async with asyncio.timeout(60):
                keys = await self.fetch(room, bundle)
        except (TimeoutError, ConnectionRetriesExhausted):
            keys = None
        except HttpError as error:
            keys = None if error.status in (408, 429) or error.status >= 500 else []
            if keys is not None:
                logger.warning("Could not download room history: %s", error)
        except (
            EncryptionError,
            ValueError,
            OverflowError,
            RecursionError,
            ResponseTooLarge,
        ):
            logger.warning("Ignoring invalid room history bundle for %s", room)
            keys = []
        if keys is None:
            if self.bundles.get(key) is bundle:
                self.retry[bundle["id"]] = (
                    attempt + 1,
                    time() + min(2 ** min(attempt, 9), 300),
                )
            session._changed.set()
            return
        saved = bundle.get("saved", False)
        for first in range(0, len(keys), CHUNK):
            async with session._store.async_transaction(
                phase="history_keys", on_body_error=session._poison
            ):
                if self.invites.get(room) is not invite or not self.due(room):
                    break
                for inbound in keys[first : first + CHUNK]:
                    saved |= (
                        session._crypto.olm.merge_inbound_group_session(inbound)
                        is not None
                    )
                if (
                    saved
                    and not bundle.get("saved")
                    and self.bundles.get(key) is bundle
                ):
                    bundle["saved"] = True
                    self.write("history_bundle", key, bundle)
            await asyncio.sleep(0)
        async with session._store.async_transaction(
            phase="history", on_body_error=session._poison
        ):
            if self.bundles.get(key) is bundle:
                self.write("history_bundle", key, None)
                del self.bundles[key]
            if saved:
                record = SyncRecord(
                    RecordKind.ROOM_HISTORY, room, {"sender": bundle["sender"]}
                )
                self.pending[room] = session._store.publish((record,)).sequence
        self.retry.pop(bundle["id"], None)
        session._changed.set()
