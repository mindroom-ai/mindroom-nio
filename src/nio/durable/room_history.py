"""Receive Olm bundles, pair them with local join intents, and import room keys.

Olm calls receive inside sync capture. The membership transaction calls accept;
run and direct joins call kick after committing that state.
"""

from __future__ import annotations

import asyncio
import json
from contextlib import suppress
from sqlite3 import Error as DatabaseError
from time import time
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit
from uuid import uuid4

import vodozemac

from ..api import Api
from ..crypto import InboundGroupSession, Olm, decrypt_attachment, logger
from ..exceptions import EncryptionError, LocalProtocolError
from ..responses import KeysQueryResponse
from .model import RecordKind, SyncRecord, decode_records, encode_json
from .transport import ConnectionRetriesExhausted, HttpError, ResponseTooLarge

if TYPE_CHECKING:
    from .client import DurableSync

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
                [bundle["sender_key"]],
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
        self, room: str, sender: str, sender_key: str, device: dict, file: dict
    ) -> None:
        """Keep the newest authenticated notice for this room and sender."""
        key = encode_json([room, sender])
        if old := self.bundles.get(key):
            self.retry.pop(old["id"], None)
        bundle = {
            "id": uuid4().hex,
            "received_at": time(),
            "sender": sender,
            "sender_key": sender_key,
            "device": device,
            "file": file,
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

    async def accept_direct(self, room: str, sender: str) -> None:
        async with self.session._store.async_transaction(
            phase="history", on_body_error=self.session._poison
        ):
            self.accept(room, sender, direct=True)
        self.kick()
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

    def kick(self) -> None:
        """Wake the importer without holding the sync poll open."""
        if self.session._running is not None and not self.session.closing:
            self.wake.set()
            if (
                self.task is None or self.task.done() and self.task.exception() is None
            ) and (self.bundles or self.invites):
                self.task = asyncio.create_task(self.run())

    async def run(self) -> None:
        session = self.session
        while True:
            await session._make_durable()
            now = time()
            expired = [
                (kind, entries, key, value)
                for kind, entries, timestamp, age in (
                    ("history_invite", self.invites, "accepted_at", INVITE_AGE),
                    ("history_bundle", self.bundles, "received_at", BUNDLE_AGE),
                )
                for key, value in entries.items()
                if now - value[timestamp] >= age
            ]
            if expired:
                async with session._store.async_transaction(
                    phase="history", on_body_error=session._poison
                ):
                    for kind, entries, key, value in expired:
                        if entries.get(key) is value:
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

    async def fetch(self, room: str, bundle: dict) -> list[InboundGroupSession]:
        """Check the inviter against current keys before fetching the attachment."""
        session = self.session
        user, stored = bundle["sender"], bundle["device"]
        method, path, data = Api.keys_query("", {user})
        response = await session._transport.request(method, path, data)
        try:
            payload = json.loads(response)
            if not isinstance(payload, dict):
                raise ValueError("expected a keys query object")
            query = KeysQueryResponse.from_dict(payload, {user})
        except (ValueError, TypeError, RecursionError) as error:
            raise ConnectionRetriesExhausted from error
        if not isinstance(query, KeysQueryResponse) or not isinstance(
            query.device_keys.get(user), dict
        ):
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
                self.retry[bundle["id"]] = (
                    attempt + 1,
                    time() + min(2 ** min(attempt, 9), 300),
                )
            session._changed.set()
            return
        saved = bundle.get("saved", False)
        for offset in range(0, len(keys), CHUNK):
            async with session._store.async_transaction(
                phase="history_keys", on_body_error=session._poison
            ):
                if self.invites.get(room) is not invite or not self.due(room):
                    break
                for inbound in keys[offset : offset + CHUNK]:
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
