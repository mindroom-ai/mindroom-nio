"""Tests for the fork's self-managed cross-signing identities."""

import sys

import pytest
import vodozemac

from nio.api import Api
from nio.crypto.cross_signing import (
    CrossSigningIdentity,
    cross_signing_sidecar_path,
    sign_json,
)

ALICE = "@alice:example.org"


def _verify(public_key_b64, json_dict, signature_b64):
    unsigned = {
        key: value
        for key, value in json_dict.items()
        if key not in ("signatures", "unsigned")
    }
    message = Api.to_canonical_json(unsigned).encode("utf-8")
    public_key = vodozemac.Ed25519PublicKey.from_base64(public_key_b64)
    signature = vodozemac.Ed25519Signature.from_base64(signature_b64)
    public_key.verify_signature(message, signature)


class TestCrossSigning:
    def test_master_key_payload_shape(self):
        identity = CrossSigningIdentity.generate(ALICE)
        payload = identity.master_key_payload()

        assert payload["user_id"] == ALICE
        assert payload["usage"] == ["master"]
        assert payload["keys"] == {
            f"ed25519:{identity.master_public_key}": identity.master_public_key
        }

    def test_self_signing_key_is_signed_by_master(self):
        identity = CrossSigningIdentity.generate(ALICE)
        payload = identity.self_signing_key_payload()

        assert payload["usage"] == ["self_signing"]
        signature = payload["signatures"][ALICE][
            f"ed25519:{identity.master_public_key}"
        ]
        _verify(identity.master_public_key, payload, signature)

    def test_device_signature_verifies_with_self_signing_key(self):
        identity = CrossSigningIdentity.generate(ALICE)
        device_keys = {
            "algorithms": ["m.olm.v1.curve25519-aes-sha2", "m.megolm.v1.aes-sha2"],
            "device_id": "DEVICEID",
            "user_id": ALICE,
            "keys": {"curve25519:DEVICEID": "curve", "ed25519:DEVICEID": "ed"},
            "signatures": {ALICE: {"ed25519:DEVICEID": "own-device-signature"}},
        }

        signed = identity.signed_device_payload(device_keys)

        assert "unsigned" not in signed
        signature = signed["signatures"][ALICE][
            f"ed25519:{identity.self_signing_public_key}"
        ]
        _verify(identity.self_signing_public_key, device_keys, signature)

    def test_signature_excludes_signatures_and_unsigned(self):
        identity = CrossSigningIdentity.generate(ALICE)
        bare = {"user_id": ALICE, "usage": ["master"]}
        decorated = dict(bare, signatures={"x": {}}, unsigned={"y": 1})

        assert sign_json(identity.master_seed, bare) == sign_json(
            identity.master_seed, decorated
        )

    def test_persistence_roundtrip(self, tmp_path):
        identity = CrossSigningIdentity.generate(ALICE)
        identity.uploaded = True
        identity.signed_devices = ["DEVICEID"]
        sidecar = cross_signing_sidecar_path(str(tmp_path), ALICE)

        identity.save(sidecar)
        loaded = CrossSigningIdentity.load(sidecar)

        assert loaded is not None
        assert loaded.user_id == ALICE
        assert loaded.master_seed == identity.master_seed
        assert loaded.self_signing_seed == identity.self_signing_seed
        assert loaded.uploaded is True
        assert loaded.signed_devices == ["DEVICEID"]
        assert loaded.master_public_key == identity.master_public_key

    def test_load_missing_returns_none(self, tmp_path):
        sidecar = cross_signing_sidecar_path(str(tmp_path), ALICE)
        assert CrossSigningIdentity.load(sidecar) is None

    def test_load_corrupt_raises_instead_of_rotating(self, tmp_path):
        # A corrupt existing sidecar must not look "absent"; returning None
        # would make ensure_cross_signing rotate keys and break signatures.
        sidecar = cross_signing_sidecar_path(str(tmp_path), ALICE)
        sidecar.parent.mkdir(parents=True, exist_ok=True)
        sidecar.write_text("not json")
        with pytest.raises(ValueError):  # noqa: PT011
            CrossSigningIdentity.load(sidecar)

    def test_sidecar_path_contains_user_id_traversal(self, tmp_path):
        # A malicious homeserver could return a user_id with path separators;
        # the sidecar path must never escape the store directory.
        store = tmp_path / "store"
        assert cross_signing_sidecar_path(str(store), ALICE).parent == store.resolve()

        evil = cross_signing_sidecar_path(
            str(store), "@alice/../../../tmp/evil:example.org"
        )
        assert evil.parent == store.resolve()
        assert "/tmp/evil" not in str(evil)

    @pytest.mark.skipif(sys.platform == "win32", reason="requires POSIX mode bits")
    def test_save_creates_owner_only_file(self, tmp_path):
        identity = CrossSigningIdentity.generate(ALICE)
        sidecar = cross_signing_sidecar_path(str(tmp_path), ALICE)

        identity.save(sidecar)

        assert (sidecar.stat().st_mode & 0o777) == 0o600


@pytest.mark.parametrize(
    "change",
    [
        None,
        "device",
        "self_signing",
        "wrong_usage",
        "extra_key",
        "wrong_id",
        "wrong_owner",
    ],
)
def test_device_cross_signing_chain(change):
    from nio.crypto import Olm
    from nio.crypto.cross_signing import CrossSigningIdentity
    from nio.store import SqliteMemoryStore

    user = "@alice:example.org"
    olm = Olm(user, "DEVICE", SqliteMemoryStore(user, "DEVICE"))
    identity = CrossSigningIdentity.generate(user)
    device = identity.signed_device_payload(olm.share_keys()["device_keys"])
    master = identity.master_key_payload()
    self_signing = identity.self_signing_key_payload()
    if change == "device":
        device["signatures"][user].clear()
    elif change == "self_signing":
        self_signing["signatures"][user].clear()
    elif change == "wrong_usage":
        master["usage"] = ["self_signing"]
    elif change == "extra_key":
        master["keys"].update(self_signing["keys"])
    elif change == "wrong_id":
        key = identity.master_public_key
        master["keys"] = {"ed25519:other": key}
    elif change == "wrong_owner":
        master["user_id"] = "@mallory:example.org"
    assert Olm.is_cross_signed_device(
        user, device, {user: master}, {user: self_signing}
    ) == (change is None)
