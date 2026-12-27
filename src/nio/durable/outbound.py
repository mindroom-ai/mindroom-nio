"""Coordinate outbound crypto, retaining HTTP requests unless asked not to."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING
from uuid import uuid4

from .._json_copy import decode_event_json
from ..api import Api
from ..client.base_client import _SyncItem
from ..event_builders import ToDeviceMessage
from ..events import MegolmEvent, RoomKeyRequest
from ..exceptions import (
    LocalProtocolError,
    OlmUnverifiedDeviceError,
    RoomRecipientsChangedError,
)
from ..responses import (
    ErrorResponse,
    JoinedMembersResponse,
    KeysClaimResponse,
    KeysQueryResponse,
    KeysUploadResponse,
    Response,
    RoomKeyRequestResponse,
    ShareGroupSessionResponse,
    ToDeviceResponse,
)
from .codec import freeze_event
from .crypto import CryptoRequest

if TYPE_CHECKING:
    from ..client.async_client import _HttpBinding
    from ..crypto.device import OlmDevice
    from ..crypto.to_device import EncryptedToDevice
    from .client import DurableSync

_VOLATILE_MAX_PER_DEVICE = 24


class OutboundCrypto:
    def __init__(self, session: DurableSync):
        self.session = session
        self.client = session.client
        self.store = session._store
        self.crypto = session._crypto
        self.member_cache: dict[str, list[str] | None] = {}
        self.maintenance_due = self.client.should_claim_keys
        self._unsent_check: tuple[CryptoRequest, Callable[[], None]] | None = None
        self._volatile_semaphores: dict[str, tuple[asyncio.Semaphore, int]] = {}

    @asynccontextmanager
    async def _volatile_slot(self, curve25519: str) -> AsyncIterator[None]:
        slots = self._volatile_semaphores
        if curve25519 not in slots:
            slots[curve25519] = asyncio.Semaphore(_VOLATILE_MAX_PER_DEVICE), 0
        semaphore, count = slots[curve25519]
        slots[curve25519] = semaphore, count + 1
        try:
            async with semaphore:
                yield
        finally:
            _, count = slots[curve25519]
            if count == 1:
                del slots[curve25519]
            else:
                slots[curve25519] = semaphore, count - 1

    def invalidate_users(self, users: Iterable[str]) -> None:
        changed = set(users)
        for room_id, group in list(self.crypto.olm.outbound_group_sessions.items()):
            recipients = self.member_cache.get(room_id) or ()
            if changed.intersection(recipients) or any(
                user_id in changed for user_id, _ in group.users_shared_with
            ):
                self.client.invalidate_outbound_session(room_id)

    def transaction(self):
        self.session._assert_active()
        return self.store.transaction(
            phase="crypto", on_body_error=self.session._poison
        )

    def async_transaction(self):
        self.session._assert_active()
        return self.store.async_transaction(
            phase="crypto", on_body_error=self.session._poison
        )

    def change_key_share(self, event: RoomKeyRequest, cancel: bool = False) -> bool:
        with self.transaction():
            changed = self.crypto.change_key_share(event, cancel=cancel)
        if changed:
            self.maintenance_due = True
        self.session._changed.set()
        if changed and self.session._poll is not None:
            self.session._poll.cancel()
        return changed

    @asynccontextmanager
    async def _locked(self) -> AsyncIterator[_HttpBinding]:
        http_binding = self.client._http_binding()
        async with self.session._crypto_lock:
            http_binding.check(self.client)
            yield http_binding

    def has_unsent_check(self) -> bool:
        return self._unsent_check is not None

    def clear_unsent_check(self) -> None:
        self._unsent_check = None

    async def revalidate_unsent_on_close(self) -> None:
        if check := self._unsent_check:
            await self._revalidate_unsent(check[0], closing=True)

    async def _revalidate_unsent(
        self, request: CryptoRequest, *, reraise: bool = False, closing: bool = False
    ) -> bool:
        check = self._unsent_check
        if check is None or check[0] != request:
            return True
        # Drain newer commits so transport need not suspend again before HTTP.
        await (self.store.make_durable() if closing else self.session._make_durable())
        if self._unsent_check is not check:
            pending = self.crypto._pending()
            return pending is not None and pending[0] == request
        try:
            check[1]()
        except LocalProtocolError:
            async with (
                self.store.async_transaction(
                    phase="close", on_body_error=self.session._poison
                )
                if closing
                else self.async_transaction()
            ):
                self.crypto.discard_unsent_to_device(request)
                self._unsent_check = None
            if reraise:
                raise
            return False
        return True

    async def _send(
        self, request: CryptoRequest, *, http_binding: _HttpBinding
    ) -> Response:
        http_binding.check(self.client)
        if self._unsent_check is not None and self._unsent_check[0] == request:
            # From the first attempt on, retries use the exact retained request.
            self._unsent_check = None
        body = await self.session._transport.request(
            request.method, request.path, request.body
        )
        decoded = decode_event_json(body)
        async with self.async_transaction():
            response, observations = self.crypto.apply(request, decoded)
            if isinstance(response, ErrorResponse):
                raise LocalProtocolError("invalid durable crypto response")
            if observations:
                self.session._publish_records(
                    tuple(
                        freeze_event(_SyncItem("to_device", event))
                        for event in observations
                    )
                )
        self.session._changed.set()
        return response

    async def _finish_pending(
        self, http_binding: _HttpBinding | None = None
    ) -> Response | None:
        if http_binding is None:
            http_binding = self.client._http_binding()
        await self.session._make_durable()
        if (pending := self.crypto._pending()) and await self._revalidate_unsent(
            pending[0]
        ):
            return await self._send(pending[0], http_binding=http_binding)
        return None

    async def _retain_and_send[ResponseT: Response](
        self,
        response_type: type[ResponseT],
        enqueue: Callable[[], CryptoRequest],
        *,
        http_binding: _HttpBinding,
    ) -> ResponseT:
        http_binding.check(self.client)
        async with self.async_transaction():
            request = enqueue()
        response = await self._send(request, http_binding=http_binding)
        assert isinstance(response, response_type)
        return response

    async def maintain(self) -> None:
        async with self._locked() as http_binding:
            await self.session._make_durable()
            self.maintenance_due = False
            completed: set[str] = set()
            while self.crypto.has_due_request(completed=completed):
                http_binding.check(self.client)
                async with self.async_transaction():
                    request = self.crypto.next_request(completed=completed)
                if request is None:
                    return
                if await self._revalidate_unsent(request):
                    await self._send(request, http_binding=http_binding)
                    completed.add(request.kind)

    async def to_device(
        self, message: ToDeviceMessage, tx_id: str | None = None
    ) -> ToDeviceResponse:
        async with self._locked() as http_binding:
            await self.session._make_durable()
            if self.crypto.is_discarded_message(message):
                raise LocalProtocolError(
                    "to-device message was discarded before sending"
                )
            if pending := self.crypto._pending():
                request, message_id = pending
                matches = request.request_id == tx_id or any(
                    key == message_id and previous is message
                    for key, previous in self.crypto._messages
                )
                if matches:
                    if not await self._revalidate_unsent(request, reraise=True):
                        raise LocalProtocolError(
                            "to-device message was discarded before sending"
                        )
                    response = await self._send(request, http_binding=http_binding)
                    assert isinstance(response, ToDeviceResponse)
                    return response
            http_binding.check(self.client)
            await self._finish_pending(http_binding)
            return await self._retain_and_send(
                ToDeviceResponse,
                lambda: self.crypto.enqueue_message(message, request_id=tx_id),
                http_binding=http_binding,
            )

    async def encrypted_to_device(
        self, operation: EncryptedToDevice, tx_id: str | None
    ) -> ToDeviceResponse:
        async with self._locked() as http_binding:
            await self.session._make_durable()
            pending, fingerprint = self.crypto._pending_state()
            if pending is not None:
                same_id = pending[0].request_id == tx_id
                if same_id and fingerprint != operation.fingerprint:
                    raise LocalProtocolError(
                        "transaction ID belongs to different encrypted content"
                    )
                if (
                    same_id or (tx_id is None and fingerprint == operation.fingerprint)
                ) and await self._revalidate_unsent(pending[0]):
                    response = await self._send(pending[0], http_binding=http_binding)
                    assert isinstance(response, ToDeviceResponse)
                    return response
            http_binding.check(self.client)
            query = await self._keys_query({operation.message.recipient})
            device = operation.resolve(self.crypto.olm, query)
            if self.crypto.olm.session_store.get(device.curve25519) is None:
                http_binding.check(self.client)
                await self._keys_claim({device.user_id: [device.id]})

            def check_recipient() -> None:
                recipient = operation.resolve(self.crypto.olm, query)
                if recipient is not device or recipient.curve25519 != curve25519:
                    raise LocalProtocolError(
                        "encrypted to-device recipient changed before sending"
                    )

            # Resolution can fail before touching an Olm ratchet.
            http_binding.check(self.client)
            await self.session._make_durable()
            device = operation.resolve(self.crypto.olm, query)
            curve25519 = device.curve25519
            if self.crypto.olm.session_store.get(curve25519) is None:
                raise LocalProtocolError(
                    "encrypted to-device key claim supplied no valid session"
                )
            async with self.async_transaction():
                message = operation.encrypt(self.crypto.olm, device)
                request = self.crypto.enqueue_message(
                    message,
                    request_id=tx_id,
                    encrypted_fingerprint=operation.fingerprint,
                )
                self._unsent_check = (request, check_recipient)
            await self._revalidate_unsent(request, reraise=True)
            response = await self._send(request, http_binding=http_binding)
            assert isinstance(response, ToDeviceResponse)
            return response

    async def volatile_encrypted_to_device(
        self, operation: EncryptedToDevice
    ) -> ToDeviceResponse:
        http_binding = self.client._http_binding()
        olm = self.crypto.olm
        recipient = operation.message.recipient

        def check_active() -> None:
            self.session._assert_active()
            http_binding.check(self.client)

        def check_target() -> tuple[OlmDevice | None, LocalProtocolError | None]:
            try:
                device = operation.resolve_local(olm)
            except LocalProtocolError as error:
                return None, error
            if (
                device is None
                or olm.session_store.get(device.curve25519) is None
                or recipient in olm.users_for_key_query
                or self.crypto.has_pending_query_for(recipient)
                or self.crypto.has_pending_to_device_for(recipient, device.id)
                or any(
                    w.user_id == recipient and w.id == device.id
                    for w in olm.wedged_devices
                )
            ):
                return None, None
            return device, None

        http_binding.check(self.client)
        await self.session._make_durable()
        http_binding.check(self.client)
        device, refusal = check_target()
        if refusal is not None:
            raise refusal
        if device is None:
            return await self.encrypted_to_device(operation, None)
        curve25519 = device.curve25519

        def before_attempt() -> None:
            check_active()
            current = operation.resolve_local(olm)
            if current is None or current.curve25519 != curve25519:
                raise LocalProtocolError(
                    "encrypted to-device recipient changed before sending"
                )

        async with self._volatile_slot(curve25519):
            http_binding.check(self.client)
            await self.session._make_durable()
            http_binding.check(self.client)
            encrypted = None
            async with self.async_transaction():
                # Refusals have not mutated the ratchet and must not poison Olm.
                current, refusal = check_target()
                if current is not None and current.curve25519 == curve25519:
                    encrypted = operation.encrypt(olm, current)
            if refusal is not None:
                raise refusal
            if encrypted is not None:
                method, path, body = Api.to_device(
                    "", encrypted.type, encrypted.as_dict(), str(uuid4())
                )
                # Drain newer commits so transport need not suspend again before HTTP.
                await self.session._make_durable()
                raw = await self.session._transport.request(
                    method, path, body, before_attempt=before_attempt
                )
                try:
                    response = ToDeviceResponse.from_dict(
                        decode_event_json(raw), encrypted
                    )
                except ValueError as error:
                    raise LocalProtocolError(
                        "invalid durable crypto response"
                    ) from error
                if not isinstance(response, ToDeviceResponse):
                    raise LocalProtocolError("invalid durable crypto response")
                return response
            check_active()
        return await self.encrypted_to_device(operation, None)

    async def keys_upload(self) -> KeysUploadResponse:
        async with self._locked() as http_binding:
            response = await self._finish_pending(http_binding)
            if isinstance(response, KeysUploadResponse):
                return response
            if not self.client.should_upload_keys:
                raise LocalProtocolError("No key upload needed.")
            return await self._retain_and_send(
                KeysUploadResponse,
                self.crypto.enqueue_upload,
                http_binding=http_binding,
            )

    async def keys_query(self, user_set: set[str] | None = None) -> KeysQueryResponse:
        async with self._locked():
            return await self._keys_query(user_set)

    async def _keys_query(self, user_set: set[str] | None = None) -> KeysQueryResponse:
        http_binding = self.client._http_binding()
        response = await self._finish_pending(http_binding)
        if user_set is None and isinstance(response, KeysQueryResponse):
            return response
        if not (self.crypto.olm.users_for_key_query if user_set is None else user_set):
            raise LocalProtocolError("No key query required.")
        return await self._retain_and_send(
            KeysQueryResponse,
            lambda: self.crypto.enqueue_query(user_set),
            http_binding=http_binding,
        )

    async def keys_claim(self, users: Mapping[str, Iterable[str]]) -> KeysClaimResponse:
        async with self._locked():
            return await self._keys_claim(users)

    async def _keys_claim(
        self, users: Mapping[str, Iterable[str]]
    ) -> KeysClaimResponse:
        http_binding = self.client._http_binding()
        await self._finish_pending(http_binding)
        return await self._retain_and_send(
            KeysClaimResponse,
            lambda: self.crypto.enqueue_claim(dict(users)),
            http_binding=http_binding,
        )

    async def joined_members(self, room_id: str) -> JoinedMembersResponse:
        async with self._locked():
            return await self._joined_members(room_id)

    async def _joined_members(self, room_id: str) -> JoinedMembersResponse:
        self.session._assert_active()
        method, path = Api.joined_members("", room_id)
        previous = self.member_cache.get(room_id)
        self.member_cache[room_id] = None
        try:
            body = await self.session._transport.request(method, path)
            response = JoinedMembersResponse.from_dict(json.loads(body), room_id)
            if not isinstance(response, JoinedMembersResponse):
                raise LocalProtocolError("invalid joined members response")
            users = [member.user_id for member in response.members]
            room = self.client.rooms.get(room_id)
            if (
                self.session._sliding is not None
                and room
                and room.history_visibility != "joined"
            ):
                # Sliding $LAZY state can omit invites which predate the window.
                path = Api._build_path(
                    ["rooms", room_id, "members"], {"membership": "invite"}
                )
                reply = json.loads(await self.session._transport.request("GET", path))
                invites = reply.get("chunk") if isinstance(reply, dict) else None
                if not isinstance(invites, list):
                    raise LocalProtocolError("invalid invited members response")
                users.extend(
                    event["state_key"]
                    for event in invites
                    if isinstance(event, dict)
                    and event.get("type") == "m.room.member"
                    and isinstance(event.get("state_key"), str)
                    and isinstance(event.get("content"), dict)
                    and event["content"].get("membership") == "invite"
                )
            await self.session._make_durable()
            if room_id not in self.member_cache:
                raise RoomRecipientsChangedError(
                    "room membership changed during lookup"
                )
            async with self.async_transaction():
                if previous is None or set(previous) != set(users):
                    self.client.invalidate_outbound_session(room_id)
                if room_id in self.client.encrypted_rooms or (
                    (room := self.client.rooms.get(room_id)) is not None
                    and room.encrypted
                ):
                    self.crypto.olm.users_for_key_query.update(
                        set(users) - self.crypto.olm.tracked_users
                    )
                    self.crypto.capture()
                self.member_cache[room_id] = users
            if self.member_cache.get(room_id) is not users:
                raise RoomRecipientsChangedError(
                    "room membership changed during lookup"
                )
            return response
        finally:
            if self.member_cache.get(room_id) is None:
                self.member_cache.pop(room_id, None)

    async def ensure_members(self, room_id: str) -> None:
        http_binding = self.client._http_binding()
        async with self.session._crypto_lock:
            if room_id not in self.member_cache:
                http_binding.check(self.client)
                await self._joined_members(room_id)

    async def ensure_keys(self) -> None:
        """Refresh keys the caller found due, unless maintenance already did."""
        async with self._locked() as http_binding:
            await self._finish_pending(http_binding)
            if self.client.should_query_keys:
                http_binding.check(self.client)
                await self._keys_query()

    async def request_room_key(
        self, event: MegolmEvent, tx_id: str | None = None
    ) -> RoomKeyRequestResponse:
        if event.session_id in self.client.outgoing_key_requests:
            raise LocalProtocolError(
                "A key sharing request is already sent out for this session id."
            )
        assert self.client.device_id is not None
        message = event.as_key_request(self.client.user_id, self.client.device_id)
        await self.to_device(message, tx_id)
        return RoomKeyRequestResponse(
            message.request_id, message.session_id, message.room_id, message.algorithm
        )

    async def share_group_session(
        self, room_id: str, ignore_unverified_devices: bool = False
    ) -> ShareGroupSessionResponse:
        room = self.client.rooms.get(room_id)
        if room is None or not room.encrypted:
            raise LocalProtocolError("group sharing requires a joined encrypted room")
        if room_id in self.client.sharing_session:
            raise LocalProtocolError("a group share is already in flight for this room")
        http_binding = self.client._http_binding()
        self.client.sharing_session[room_id] = asyncio.Event()
        try:
            if not room.members_synced:
                await self.ensure_members(room_id)

            def current_recipients() -> set[str] | None:
                if self.client.rooms.get(room_id) is not room or not room.encrypted:
                    return None
                invites = room.invited_users.keys()
                joined_only = room.history_visibility == "joined"
                if room.members_synced:
                    return set(room.users) - invites if joined_only else set(room.users)
                fetched = self.member_cache.get(room_id)
                if fetched is None:
                    return None
                if self.session._sliding is None and not joined_only:
                    return set(fetched) | invites
                return set(fetched)

            users = current_recipients()
            if users is None:
                raise RoomRecipientsChangedError(
                    "room membership changed before sharing"
                )
            shared_history = self.client._room_shares_history(room_id)
            if (
                untracked := users
                & room.invited_users.keys() - self.crypto.olm.tracked_users
            ):
                await self.keys_query(untracked)
            claimed: set[str] = set()

            def newly_missing() -> dict[str, dict[str, str]]:
                """Return devices with no session and no claim tried in this share."""
                missing = {}
                for user, ids in self.crypto.olm.get_missing_sessions(
                    sorted(users)
                ).items():
                    store = self.crypto.olm.device_store[user]
                    needed = {
                        device: key
                        for device in ids
                        if (key := store[device].curve25519) not in claimed
                    }
                    if needed:
                        missing[user] = needed
                return missing

            olm = self.crypto.olm
            group = None

            def check_recipients() -> None:
                if (
                    current_recipients() != users
                    or self.client._room_shares_history(room_id) != shared_history
                    or (
                        group is not None
                        and olm.outbound_group_sessions.get(room_id) is not group
                    )
                ):
                    raise RoomRecipientsChangedError(
                        "room membership changed while sharing"
                    )

            while True:
                if missing := newly_missing():
                    http_binding.check(self.client)
                    claimed.update(
                        key for devices in missing.values() for key in devices.values()
                    )
                    await self.keys_claim(missing)
                async with self.session._crypto_lock:
                    http_binding.check(self.client)
                    await self._finish_pending(http_binding)
                    if newly_missing():
                        # Replay or maintenance may have found a device. Claim in
                        # its own lock turn so maintenance can run before sharing.
                        check_recipients()
                        continue
                    shared_with: set[tuple[str, str]] = set()
                    chunks = olm.share_group_session_parallel(
                        room_id,
                        sorted(users),
                        ignore_unverified_devices,
                        shared_history=shared_history,
                    )
                    while True:
                        trust_error = None
                        http_binding.check(self.client)
                        await self.session._make_durable()
                        check_recipients()
                        async with self.async_transaction():
                            try:
                                chunk = next(chunks, None)
                            except OlmUnverifiedDeviceError as error:
                                # nio checks recipients before encrypting any chunk.
                                # Keep the newly created local group session; no
                                # ratchet mutation or send needs rolling back.
                                trust_error = error
                            else:
                                group = group or olm.outbound_group_sessions[room_id]
                                if chunk is not None:
                                    recipients, content = chunk
                                    request = self.crypto.enqueue_to_device(
                                        "m.room.encrypted", content
                                    )
                                    self._unsent_check = (request, check_recipients)
                        if trust_error is not None:
                            raise trust_error
                        if chunk is None:
                            break
                        assert group is not None
                        await self._revalidate_unsent(request, reraise=True)
                        await self._send(request, http_binding=http_binding)
                        if olm.outbound_group_sessions.get(room_id) is not group:
                            raise RoomRecipientsChangedError(
                                "outbound group session changed while sharing"
                            )
                        group.users_shared_with.update(recipients)
                        shared_with.update(recipients)
                    assert group is not None
                    if olm.outbound_group_sessions.get(room_id) is not group:
                        raise RoomRecipientsChangedError(
                            "outbound group session changed while sharing"
                        )
                    group.shared = True
                    return ShareGroupSessionResponse(room_id, shared_with)
        finally:
            self.client.sharing_session.pop(room_id).set()
