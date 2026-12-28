import json
import logging
from pathlib import Path
from typing import Type

import pytest

from nio.events import TypingNoticeEvent
from nio.responses import (
    ChangePasswordError,
    ChangePasswordResponse,
    DeleteDevicesAuthResponse,
    DevicesResponse,
    DiskDownloadResponse,
    DownloadError,
    DownloadResponse,
    ErrorResponse,
    JoinedMembersError,
    JoinedMembersResponse,
    JoinResponse,
    KeysClaimResponse,
    KeysQueryError,
    KeysQueryResponse,
    KeysUploadResponse,
    LoginError,
    LoginInfoResponse,
    LoginResponse,
    LogoutResponse,
    MemoryDownloadResponse,
    ProfileGetAvatarResponse,
    ProfileGetDisplayNameResponse,
    ProfileGetResponse,
    RegisterInteractiveResponse,
    RegisterResponse,
    RoomContextError,
    RoomContextResponse,
    RoomCreateResponse,
    RoomForgetResponse,
    RoomKeyRequestError,
    RoomKeyRequestResponse,
    RoomKnockResponse,
    RoomLeaveResponse,
    RoomMessagesError,
    RoomMessagesResponse,
    RoomSendEphemeralError,
    RoomSendEphemeralResponse,
    RoomTypingResponse,
    SpaceGetHierarchyResponse,
    SyncError,
    SyncResponse,
    ThumbnailError,
    ThumbnailResponse,
    ToDeviceError,
    ToDeviceResponse,
    UploadResponse,
    _ErrorWithRoomId,
)

TEST_ROOM_ID = "!test:example.org"


def _load_response(filename):
    return json.loads(Path(filename).read_bytes())


def test_sync_response_keeps_typing_with_deep_extra_content():
    root = _load_response("tests/data/sync.json")
    [room_id] = root["rooms"]["join"]
    nested = "leaf"
    for _ in range(600):
        nested = [nested]
    root["rooms"]["join"][room_id]["ephemeral"] = {
        "events": [
            {
                "type": "m.typing",
                "content": {
                    "user_ids": ["@alice:example.org"],
                    "org.example.extra": nested,
                },
            }
        ]
    }
    response = SyncResponse.from_dict(root)
    assert isinstance(response, SyncResponse)
    [event] = response.rooms.join[room_id].ephemeral
    assert isinstance(event, TypingNoticeEvent)
    assert event.users == ["@alice:example.org"]


class TestClass:
    def test_login_parse(self):
        parsed_dict = _load_response("tests/data/login_response.json")
        response = LoginResponse.from_dict(parsed_dict)
        assert isinstance(response, LoginResponse)

    def test_login_failure_parse(self):
        parsed_dict = _load_response("tests/data/login_response_error.json")
        response = LoginResponse.from_dict(parsed_dict)
        assert isinstance(response, LoginError)

    def test_login_failure_format(self):
        parsed_dict = _load_response("tests/data/login_invalid_format.json")
        response = LoginResponse.from_dict(parsed_dict)
        assert isinstance(response, ErrorResponse)

    def test_logout_parse(self):
        parsed_dict = _load_response("tests/data/logout_response.json")
        response = LogoutResponse.from_dict(parsed_dict)
        assert isinstance(response, LogoutResponse)

    def test_change_password_parse(self):
        parsed_dict = {}
        response = ChangePasswordResponse.from_dict(parsed_dict)
        assert isinstance(response, ChangePasswordResponse)

    def test_change_password_failure_parse(self):
        parsed_dict = {"errcode": "M_FORBIDDEN", "error": "Current password incorrect"}
        response = ChangePasswordResponse.from_dict(parsed_dict)
        assert isinstance(response, ChangePasswordError)
        assert response.status_code == "M_FORBIDDEN"
        assert response.message == "Current password incorrect"

    def test_room_messages(self):
        parsed_dict = _load_response("tests/data/room_messages.json")
        response = RoomMessagesResponse.from_dict(parsed_dict, TEST_ROOM_ID)
        assert isinstance(response, RoomMessagesResponse)

    def test_keys_upload(self):
        parsed_dict = _load_response("tests/data/keys_upload.json")
        response = KeysUploadResponse.from_dict(parsed_dict)
        assert isinstance(response, KeysUploadResponse)

    def test_keys_query(self):
        parsed_dict = _load_response("tests/data/keys_query.json")
        response = KeysQueryResponse.from_dict(parsed_dict)
        assert isinstance(response, KeysQueryResponse)

    def test_keys_query_without_device_keys(self):
        response = KeysQueryResponse.from_dict(
            {"failures": {"example.org": {}}}, {"@alice:example.org"}
        )
        assert isinstance(response, KeysQueryResponse)
        assert response.device_keys == {}
        assert response.failures == {"example.org": {}}

    def test_invalid_keys_query_with_user_set_is_an_error_response(self):
        response = KeysQueryResponse.from_dict(
            {"device_keys": []}, {"@alice:example.org"}
        )
        assert isinstance(response, KeysQueryError)

    def test_keys_claim(self):
        parsed_dict = _load_response("tests/data/keys_claim.json")
        response = KeysClaimResponse.from_dict(parsed_dict, "!test:example.org")
        assert isinstance(response, KeysClaimResponse)

    def test_devices(self):
        parsed_dict = _load_response("tests/data/devices.json")
        response = DevicesResponse.from_dict(parsed_dict)
        assert isinstance(response, DevicesResponse)
        assert response.devices[0].id == "QBUAZIFURK"

    def test_delete_devices_auth(self):
        parsed_dict = _load_response("tests/data/delete_devices.json")
        response = DeleteDevicesAuthResponse.from_dict(parsed_dict)
        assert isinstance(response, DeleteDevicesAuthResponse)
        assert response.session == "xxxxxxyz"

    def test_joined_parse(self):
        parsed_dict = _load_response("tests/data/joined_members_response.json")
        response = JoinedMembersResponse.from_dict(parsed_dict, "!testroom")
        assert isinstance(response, JoinedMembersResponse)

    def test_joined_members_ignore_malformed_profiles(self):
        user = "@alice:example.org"
        response = JoinedMembersResponse.from_dict(
            {"joined": {user: {"display_name": [], "avatar_url": {}}}}, "!testroom"
        )
        assert isinstance(response, JoinedMembersResponse)
        [member] = response.members
        assert (member.user_id, member.display_name, member.avatar_url) == (
            user,
            None,
            None,
        )

    @pytest.mark.parametrize("device_id", ["", "\n"])
    def test_device_key_values_are_strings_for_every_device_id(self, device_id):
        user = "@alice:example.org"
        device = {
            "algorithms": [],
            "user_id": user,
            "device_id": device_id,
            "keys": {f"curve25519:{device_id}": []},
        }
        response = KeysQueryResponse.from_dict(
            {"device_keys": {user: {device_id: device}}}
        )
        assert isinstance(response, KeysQueryResponse)
        assert response.device_keys == {user: {}}

    def test_joined_fail(self):
        parsed_dict = {}
        response = JoinedMembersResponse.from_dict(parsed_dict, "!testroom")
        assert isinstance(response, JoinedMembersError)

    def test_upload_parse(self):
        parsed_dict = _load_response("tests/data/upload_response.json")
        response = UploadResponse.from_dict(parsed_dict)
        assert isinstance(response, UploadResponse)

    @pytest.mark.parametrize(
        ("data", "response_class"),
        [
            (Path("tests/data/file_response").read_bytes(), MemoryDownloadResponse),
            (Path("tests/data/file_response"), DiskDownloadResponse),
        ],
    )
    def test_download(self, data, response_class: Type[DownloadResponse]):
        response = response_class.from_data(data, "image/png", "example.png")
        assert isinstance(response, response_class)
        assert response.body == data
        assert response.content_type == "image/png"
        assert response.filename == "example.png"

        data = _load_response("tests/data/limit_exceeded_error.json")
        response = response_class.from_data(data, "image/png")
        assert isinstance(response, DownloadError)
        assert response.status_code == data["errcode"]

        response = response_class.from_data("123", "image/png")
        assert isinstance(response, DownloadError)

    def test_thumbnail(self):
        data = Path("tests/data/file_response").read_bytes()
        response = ThumbnailResponse.from_data(data, "image/png")
        assert isinstance(response, ThumbnailResponse)
        assert response.body == data

        data = _load_response("tests/data/limit_exceeded_error.json")
        response = ThumbnailResponse.from_data(data, "image/png")
        assert isinstance(response, ThumbnailError)
        assert response.status_code == data["errcode"]

        response = ThumbnailResponse.from_data("123", "image/png")
        assert isinstance(response, ThumbnailError)

        response = ThumbnailResponse.from_data(b"5xx error", "text/html")
        assert isinstance(response, ThumbnailError)

    def test_sync_fail(self):
        parsed_dict = {}
        response = SyncResponse.from_dict(parsed_dict, 0)
        assert isinstance(response, SyncError)

    def test_sync_parse(self):
        parsed_dict = _load_response("tests/data/sync.json")
        response = SyncResponse.from_dict(parsed_dict)
        assert isinstance(response, SyncResponse)

    def test_keyshare_request(self):
        parsed_dict = {
            "errcode": "M_LIMIT_EXCEEDED",
            "error": "Too many requests",
            "retry_after_ms": 2000,
        }
        response = RoomKeyRequestResponse.from_dict(
            parsed_dict, "1", "1", TEST_ROOM_ID, "megolm.v1"
        )
        assert isinstance(response, RoomKeyRequestError)
        response = RoomKeyRequestResponse.from_dict(
            {}, "1", "1", TEST_ROOM_ID, "megolm.v1"
        )
        assert isinstance(response, RoomKeyRequestResponse)

    def test_get_profile(self):
        parsed_dict = _load_response("tests/data/get_profile_response.json")
        response = ProfileGetResponse.from_dict(parsed_dict)
        assert isinstance(response, ProfileGetResponse)
        assert response.other_info == {"something_else": 123}

    def test_get_displayname(self):
        parsed_dict = _load_response("tests/data/get_displayname_response.json")
        response = ProfileGetDisplayNameResponse.from_dict(parsed_dict)
        assert isinstance(response, ProfileGetDisplayNameResponse)

    def test_get_avatar(self):
        parsed_dict = _load_response("tests/data/get_avatar_response.json")
        response = ProfileGetAvatarResponse.from_dict(parsed_dict)
        assert isinstance(response, ProfileGetAvatarResponse)

    def test_to_device(self):
        message = "message"
        response = ToDeviceResponse.from_dict(
            {"error": "error", "errcode": "M_UNKNOWN"}, message
        )
        assert isinstance(response, ToDeviceError)
        response = ToDeviceResponse.from_dict({}, message)
        assert isinstance(response, ToDeviceResponse)

    def test_context(self):
        response = RoomContextResponse.from_dict(
            {"error": "error", "errcode": "M_UNKNOWN"}, TEST_ROOM_ID
        )
        assert isinstance(response, RoomContextError)
        assert response.room_id == TEST_ROOM_ID

        parsed_dict = _load_response("tests/data/context.json")
        response = RoomContextResponse.from_dict(parsed_dict, TEST_ROOM_ID)

        assert isinstance(response, RoomContextResponse)

        assert response.room_id == TEST_ROOM_ID
        assert not response.events_before
        assert len(response.events_after) == 1
        assert len(response.state) == 9

    def test_limit_exceeded_error(self):
        parsed_dict = _load_response("tests/data/limit_exceeded_error.json")

        response = ErrorResponse.from_dict(parsed_dict)
        assert isinstance(response, ErrorResponse)
        assert response.retry_after_ms == parsed_dict["retry_after_ms"]

        room_id = "!SVkFJHzfwvuaIEawgC:localhost"
        response2 = _ErrorWithRoomId.from_dict(parsed_dict, room_id)
        assert isinstance(response2, _ErrorWithRoomId)
        assert response.retry_after_ms == parsed_dict["retry_after_ms"]
        assert response2.room_id == room_id

    def test_room_create(self):
        parsed_dict = _load_response("tests/data/room_id.json")
        response = RoomCreateResponse.from_dict(parsed_dict)
        assert isinstance(response, RoomCreateResponse)

    def test_join(self):
        parsed_dict = _load_response("tests/data/room_id.json")
        response = JoinResponse.from_dict(parsed_dict)
        assert isinstance(response, JoinResponse)

    def test_knock(self):
        parsed_dict = _load_response("tests/data/room_id.json")
        response = RoomKnockResponse.from_dict(parsed_dict)
        assert isinstance(response, RoomKnockResponse)

    def test_room_leave(self):
        response = RoomLeaveResponse.from_dict({})
        assert isinstance(response, RoomLeaveResponse)

    def test_room_forget(self):
        response = RoomForgetResponse.from_dict({}, TEST_ROOM_ID)
        assert isinstance(response, RoomForgetResponse)

    def test_room_typing(self):
        response = RoomTypingResponse.from_dict({}, TEST_ROOM_ID)
        assert isinstance(response, RoomTypingResponse)

    @pytest.mark.parametrize("body", [{}, {"extra": "field"}])
    def test_room_send_ephemeral(self, body):
        response = RoomSendEphemeralResponse.from_dict(body, TEST_ROOM_ID)
        assert isinstance(response, RoomSendEphemeralResponse)
        assert response.room_id == TEST_ROOM_ID

    def test_room_send_ephemeral_error(self):
        response = RoomSendEphemeralResponse.from_dict(
            {
                "errcode": "M_LIMIT_EXCEEDED",
                "error": "Too many requests",
                "retry_after_ms": 200,
            },
            TEST_ROOM_ID,
        )
        assert isinstance(response, RoomSendEphemeralError)
        assert response.status_code == "M_LIMIT_EXCEEDED"
        assert response.retry_after_ms == 200
        assert response.room_id == TEST_ROOM_ID

    def test_login_info(self):
        parsed_dict = _load_response("tests/data/login_info.json")
        response = LoginInfoResponse.from_dict(parsed_dict)
        assert isinstance(response, LoginInfoResponse)

    def test_space_get_hierarchy(self):
        parsed_dict = _load_response("tests/data/get_hierarchy_response.json")
        response = SpaceGetHierarchyResponse.from_dict(parsed_dict)
        assert isinstance(response, SpaceGetHierarchyResponse)

    def test_register(self):
        parsed_dict = _load_response("tests/data/register_response.json")
        response = RegisterResponse.from_dict(parsed_dict)
        assert isinstance(response, RegisterResponse)

    def test_register_interactive(self):
        parsed_dict = _load_response("tests/data/register_interactive_response.json")
        response = RegisterInteractiveResponse.from_dict(parsed_dict)
        assert isinstance(response, RegisterInteractiveResponse)


class TestSchemaValidationWarning:
    """Validation diagnostics identify the failure without disclosing server data."""

    def _warnings(self, caplog):
        return [
            record.getMessage()
            for record in caplog.records
            if record.name == "nio.responses" and record.levelno == logging.WARNING
        ]

    def test_error_details_remain_on_response_without_entering_logs(self, caplog):
        parsed_dict = {
            "errcode": "M_FORBIDDEN",
            "error": "You don't have permission to view this room.",
        }
        with caplog.at_level(logging.WARNING, logger="nio.responses"):
            response = RoomMessagesResponse.from_dict(parsed_dict, TEST_ROOM_ID)

        assert isinstance(response, RoomMessagesError)
        assert response.status_code == "M_FORBIDDEN"
        assert response.message == parsed_dict["error"]
        warnings = self._warnings(caplog)
        assert len(warnings) == 1
        assert parsed_dict["error"] not in warnings[0]

    def test_warning_names_the_response_exception_and_schema_rule(self, caplog):
        parsed_dict = {"errcode": "M_FORBIDDEN", "error": "denied"}
        with caplog.at_level(logging.WARNING, logger="nio.responses"):
            RoomMessagesResponse.from_dict(parsed_dict, TEST_ROOM_ID)

        warning = self._warnings(caplog)[0]
        assert "RoomMessagesResponse" in warning
        assert "ValidationError" in warning
        assert "required" in warning

    def test_warning_omits_unrelated_body_fields(self, caplog):
        # Even error bodies can carry user content.
        parsed_dict = {
            "errcode": "M_FORBIDDEN",
            "error": "denied",
            "extra_detail": "must-not-be-logged",
        }
        with caplog.at_level(logging.WARNING, logger="nio.responses"):
            RoomMessagesResponse.from_dict(parsed_dict, TEST_ROOM_ID)

        assert "must-not-be-logged" not in self._warnings(caplog)[0]

    def test_warning_omits_server_control_characters(self, caplog):
        parsed_dict = {
            "errcode": "M_FORBIDDEN\nFORGED",
            "error": "denied\rFORGED",
        }
        with caplog.at_level(logging.WARNING, logger="nio.responses"):
            RoomMessagesResponse.from_dict(parsed_dict, TEST_ROOM_ID)

        warning = self._warnings(caplog)[0]
        assert "\n" not in warning
        assert "\r" not in warning
        assert "FORGED" not in warning

    def test_warning_bounds_server_error_fields(self, caplog):
        parsed_dict = {
            "errcode": "E" * 1_000,
            "error": "x" * 1_000_000,
        }
        with caplog.at_level(logging.WARNING, logger="nio.responses"):
            RoomMessagesResponse.from_dict(parsed_dict, TEST_ROOM_ID)

        assert len(self._warnings(caplog)[0]) < 1_000

    def test_debug_does_not_dump_valid_response_body(self, caplog):
        parsed_dict = {"chunk": [], "start": "payload-secret"}
        with caplog.at_level(logging.DEBUG, logger="nio.responses"):
            response = RoomMessagesResponse.from_dict(parsed_dict, TEST_ROOM_ID)
        assert isinstance(response, RoomMessagesResponse)
        assert response.start == "payload-secret"
        assert "payload-secret" not in caplog.text

    @pytest.mark.parametrize(
        "parsed_dict",
        [{}, [], "not-a-mapping", None, {"errcode": None}, {"errcode": ["nested"]}],
        ids=["empty", "list", "string", "none", "null-errcode", "nested-errcode"],
    )
    def test_malformed_bodies_do_not_raise_from_the_log_call(self, parsed_dict, caplog):
        # The warning happens on the failure path; it must never become the thing that
        # raises, whatever shape the body turned out to be.
        with caplog.at_level(logging.WARNING, logger="nio.responses"):
            response = RoomMessagesResponse.from_dict(parsed_dict, TEST_ROOM_ID)

        assert isinstance(response, RoomMessagesError)
        assert len(self._warnings(caplog)) == 1
