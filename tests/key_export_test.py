import json
from os import path
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis.strategies import binary
from unpaddedbase64 import encode_base64

from nio import EncryptionError
from nio.crypto import Olm, key_export
from nio.crypto.key_export import (
    FOOTER,
    HEADER,
    decrypt,
    decrypt_and_read,
    encrypt,
    encrypt_and_save,
)
from nio.store import DefaultStore

TEST_ROOM = "!test:example.org"


class TestClass:
    @given(binary())
    def test_encrypt(self, data):
        passphrase = "A secret"
        ciphertext = encrypt(data, passphrase, count=10)
        plaintext = decrypt(ciphertext, passphrase)

        assert data == plaintext

    def test_encrypt_rounds(self, benchmark):
        data = b"data"
        passphrase = "A secret"
        benchmark(encrypt, data, passphrase, count=10000)

    def test_decrypt_failure(self):
        data = b"data"
        passphrase = "A secret"
        ciphertext = encrypt(data, passphrase, count=10)

        with pytest.raises(
            ValueError, match="HMAC check failed for encrypted payload."
        ):
            decrypt(ciphertext, "Fake key")

    def test_unicode_passphrase(self):
        assert (
            decrypt(encrypt(b"example", "test 🔑", count=10), "test 🔑") == b"example"
        )

    @pytest.mark.parametrize("count", [0, 10_000_001])
    def test_refuses_unsafe_round_counts_before_derivation(self, monkeypatch, count):
        def unexpected_derivation(*args, **kwargs):
            pytest.fail("invalid round count reached PBKDF2")

        monkeypatch.setattr(key_export, "PBKDF2", unexpected_derivation)
        with pytest.raises(ValueError, match="round count"):
            encrypt(b"data", "pass", count=count)
        payload = b"\x01" + bytes(32) + count.to_bytes(4, "big") + bytes(32)
        with pytest.raises(ValueError, match="round count"):
            decrypt(encode_base64(payload), "pass")

    @pytest.mark.parametrize("malformed_armor", ["", "!", "AQA", "☃"])
    def test_import_rejects_bad_armor(self, tmp_path, malformed_armor):
        file = tmp_path / "keys"
        file.write_text(f"{HEADER}\n{malformed_armor}\n{FOOTER}", encoding="utf-8")
        with pytest.raises(
            EncryptionError, match="^Could not read the Matrix key export"
        ):
            Olm.import_keys_static(str(file), "pass")

    def test_encrypt_file(self, tempdir):
        data = b"data"
        passphrase = "A secret"
        file = path.join(tempdir, "keys_file")

        encrypt_and_save(data, file, passphrase, count=10)

        plaintext = decrypt_and_read(file, passphrase)
        assert plaintext == data

    def test_export(self, tempdir):
        user_id = "ephemeral"
        device_id = "DEVICEID"

        file = path.join(tempdir, "keys_file")

        store = DefaultStore(user_id, device_id, tempdir, "")
        olm = Olm(user_id, device_id, store)
        olm.create_outbound_group_session(TEST_ROOM)

        out_session = olm.outbound_group_sessions[TEST_ROOM]

        assert olm.inbound_group_store.get(
            TEST_ROOM, olm.account.identity_keys["curve25519"], out_session.id
        )
        olm.export_keys(file, "pass")

        alice_store = DefaultStore("alice", device_id, tempdir, "")
        alice = Olm("alice", device_id, alice_store)

        assert not alice.inbound_group_store.get(
            TEST_ROOM, olm.account.identity_keys["curve25519"], out_session.id
        )

        alice.import_keys(file, "pass")

        assert alice.inbound_group_store.get(
            TEST_ROOM, olm.account.identity_keys["curve25519"], out_session.id
        )

    @pytest.mark.parametrize("claimed_keys", [{}, None, [], {"ed25519": 1}])
    def test_skips_entries_without_a_claimed_signing_key(self, tmp_path, claimed_keys):
        store = DefaultStore("alice", "DEVICEID", str(tmp_path), "")
        olm = Olm("alice", "DEVICEID", store)
        olm.create_outbound_group_session(TEST_ROOM)
        file = str(tmp_path / "keys")
        olm.export_keys(file, "pass", count=10)
        (good,) = json.loads(decrypt_and_read(file, "pass"))
        skipped = {**good, "sender_claimed_keys": claimed_keys}
        mixed = str(tmp_path / "mixed")
        encrypt_and_save(json.dumps([skipped, good]).encode(), mixed, "pass", count=10)

        (session,) = Olm.import_keys_static(mixed, "pass")
        assert session.id == olm.outbound_group_sessions[TEST_ROOM].id

    def test_unencrypted_import(self, tempdir):
        device_id = "DEVICEID"
        file = Path(tempdir, "keys_file")
        file.write_text("{}")

        alice_store = DefaultStore("alice", device_id, tempdir, "")
        alice = Olm("alice", device_id, alice_store)
        with pytest.raises(EncryptionError):
            alice.import_keys(str(file), "pass")

    def test_invalid_json(self, tempdir):
        device_id = "DEVICEID"
        file = path.join(tempdir, "keys_file")

        encrypt_and_save(b"{sessions: [{}]}", file, "pass", count=10)

        alice_store = DefaultStore("alice", device_id, tempdir, "")
        alice = Olm("alice", device_id, alice_store)

        with pytest.raises(EncryptionError):
            alice.import_keys(file, "pass")

    @pytest.mark.parametrize(
        "payload",
        [
            {"sessions": [{"session_key": "private-test-value"}]},
            "private-test-value",
            ["private-test-value"],
            [
                {
                    "session_key": "private-test-value",
                    "sender_claimed_keys": {"ed25519": "example"},
                }
            ],
        ],
    )
    def test_invalid_json_schema(self, tmp_path, caplog, payload):
        file = str(tmp_path / "keys_file")
        encrypt_and_save(json.dumps(payload).encode(), file, "pass", count=10)

        with pytest.raises(
            EncryptionError, match="^Could not read the Matrix key export"
        ):
            Olm.import_keys_static(file, "pass")
        assert "Could not read the Matrix key export" in caplog.text
        assert "private-test-value" not in caplog.text
