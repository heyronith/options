"""Offline G2-prep object-store gates — no network, no credentials required."""

from __future__ import annotations

import pytest

from optionsbeta.storage.r2_client import (
    FakeObjectStore,
    assert_g2_synthetic_authorized,
    require_synthetic_only_env,
)
from optionsbeta.storage.rights import RightsDenied


def test_fake_store_immutable_keys_and_checksum() -> None:
    store = FakeObjectStore()
    head = store.put_bytes("run/a/part-1.parquet", b"trusted-synthetic")
    assert head.size_bytes == len(b"trusted-synthetic")
    assert store.get_bytes("run/a/part-1.parquet") == b"trusted-synthetic"
    assert store.head("run/a/part-1.parquet") == head
    with pytest.raises(RightsDenied, match="immutable key"):
        store.put_bytes("run/a/part-1.parquet", b"overwrite")
    assert store.delete("missing") is True
    assert store.delete("run/a/part-1.parquet") is True
    assert store.get_bytes("run/a/part-1.parquet") is None
    # Mutable HEAD-style overwrite allowed when immutable=False.
    store.put_bytes("commits/HEAD.json", b"v1", immutable=False)
    store.put_bytes("commits/HEAD.json", b"v2", immutable=False)
    assert store.get_bytes("commits/HEAD.json") == b"v2"


def test_g2_authorization_fail_closed() -> None:
    with pytest.raises(RightsDenied, match="G2 synthetic R2 not authorized"):
        assert_g2_synthetic_authorized(owner_authorized=False)


def test_env_validation_exact_host_and_bucket() -> None:
    with pytest.raises(RightsDenied, match="missing"):
        require_synthetic_only_env({})
    acct = "0123456789abcdef0123456789abcdef"
    with pytest.raises(RightsDenied, match="exactly https"):
        require_synthetic_only_env(
            {
                "R2_ACCOUNT_ID": acct,
                "R2_ACCESS_KEY_ID": "key",
                "R2_SECRET_ACCESS_KEY": "secret",
                "R2_BUCKET": "optionsbeta-synth-dev",
                "R2_ENDPOINT": "http://insecure.example",
            }
        )
    with pytest.raises(RightsDenied, match="exactly https"):
        require_synthetic_only_env(
            {
                "R2_ACCOUNT_ID": acct,
                "R2_ACCESS_KEY_ID": "key",
                "R2_SECRET_ACCESS_KEY": "secret",
                "R2_BUCKET": "optionsbeta-synth-dev",
                "R2_ENDPOINT": f"https://{acct}.r2.cloudflarestorage.com/extra",
            }
        )
    with pytest.raises(RightsDenied, match="32-character R2 S3 Access Key ID"):
        require_synthetic_only_env(
            {
                "R2_ACCOUNT_ID": acct,
                "R2_ACCESS_KEY_ID": "x" * 64,
                "R2_SECRET_ACCESS_KEY": "y" * 64,
                "R2_BUCKET": "optionsbeta-synth-dev",
                "R2_ENDPOINT": f"https://{acct}.r2.cloudflarestorage.com/",
            }
        )
    parsed = require_synthetic_only_env(
        {
            "R2_ACCOUNT_ID": acct,
            "R2_ACCESS_KEY_ID": "k" * 32,
            "R2_SECRET_ACCESS_KEY": "s" * 64,
            "R2_BUCKET": "optionsbeta-synth-dev",
            "R2_ENDPOINT": f"https://{acct}.r2.cloudflarestorage.com/",
        }
    )
    assert parsed["endpoint"] == f"https://{acct}.r2.cloudflarestorage.com"
    assert parsed["bucket"] == "optionsbeta-synth-dev"
