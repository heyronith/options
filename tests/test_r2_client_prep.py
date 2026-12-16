"""Offline G2-prep object-store gates — no network, no credentials required."""

from __future__ import annotations

import pytest

from optionsbeta.storage.r2_client import (
    FakeObjectStore,
    assert_g2_synthetic_authorized,
    build_live_r2_client,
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


def test_g2_authorization_and_live_builder_fail_closed() -> None:
    with pytest.raises(RightsDenied, match="G2 synthetic R2 not authorized"):
        assert_g2_synthetic_authorized(owner_authorized=False)
    with pytest.raises(RightsDenied, match="G2 synthetic R2 not authorized"):
        build_live_r2_client(owner_authorized=False, env={})


def test_env_validation_without_logging_secrets() -> None:
    with pytest.raises(RightsDenied, match="missing"):
        require_synthetic_only_env({})
    with pytest.raises(RightsDenied, match="https://"):
        require_synthetic_only_env(
            {
                "R2_ACCOUNT_ID": "acct",
                "R2_ACCESS_KEY_ID": "key",
                "R2_SECRET_ACCESS_KEY": "secret",
                "R2_BUCKET": "optionsbeta-synth-dev",
                "R2_ENDPOINT": "http://insecure.example",
            }
        )
    parsed = require_synthetic_only_env(
        {
            "R2_ACCOUNT_ID": "acct",
            "R2_ACCESS_KEY_ID": "key",
            "R2_SECRET_ACCESS_KEY": "secret",
            "R2_BUCKET": "optionsbeta-synth-dev",
            "R2_ENDPOINT": "https://acct.r2.cloudflarestorage.com/",
        }
    )
    assert parsed["endpoint"] == "https://acct.r2.cloudflarestorage.com"
    assert parsed["bucket"] == "optionsbeta-synth-dev"
    with pytest.raises(RightsDenied, match="live R2 client not unlocked"):
        build_live_r2_client(
            owner_authorized=True,
            env={
                "R2_ACCOUNT_ID": "acct",
                "R2_ACCESS_KEY_ID": "key",
                "R2_SECRET_ACCESS_KEY": "secret",
                "R2_BUCKET": "optionsbeta-synth-dev",
                "R2_ENDPOINT": "https://acct.r2.cloudflarestorage.com",
            },
        )
