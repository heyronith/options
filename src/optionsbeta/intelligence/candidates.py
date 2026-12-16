"""Pinned Phase 4 forecast candidates. Defaults remain Kronos-mini and Chronos-2."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class KronosCandidate:
    name: str
    model_dir: str
    tokenizer_dir: str
    model_revision: str
    tokenizer_revision: str
    max_context: int
    model_hash_key: str
    tokenizer_hash_key: str


@dataclass(frozen=True, slots=True)
class ChronosCandidate:
    name: str
    model_dir: str
    revision: str
    package_version: str
    family: str
    hash_key: str


KRONOS_CANDIDATES = {
    "Kronos-mini": KronosCandidate(
        name="Kronos-mini",
        model_dir="kronos-mini",
        tokenizer_dir="kronos-tokenizer-2k",
        model_revision="f4e68697d9d5aed55cef5c96aabc3376bcad9f81",
        tokenizer_revision="26966d0035065a0cae0ebad7af8ece35bc1fb51c",
        max_context=2048,
        model_hash_key="models/kronos-mini/model.safetensors",
        tokenizer_hash_key="models/kronos-tokenizer-2k/model.safetensors",
    ),
    "Kronos-small": KronosCandidate(
        name="Kronos-small",
        model_dir="kronos-small",
        tokenizer_dir="kronos-tokenizer-base",
        model_revision="901c26c1332695a2a8f243eb2f37243a37bea320",
        tokenizer_revision="0e0117387f39004a9016484a186a908917e22426",
        max_context=512,
        model_hash_key="models/kronos-small/model.safetensors",
        tokenizer_hash_key="models/kronos-tokenizer-base/model.safetensors",
    ),
    "Kronos-base": KronosCandidate(
        name="Kronos-base",
        model_dir="kronos-base",
        tokenizer_dir="kronos-tokenizer-base",
        model_revision="2b554741eca47781b64468546e77fef3e85130e6",
        tokenizer_revision="0e0117387f39004a9016484a186a908917e22426",
        max_context=512,
        model_hash_key="models/kronos-base/model.safetensors",
        tokenizer_hash_key="models/kronos-tokenizer-base/model.safetensors",
    ),
}

CHRONOS_CANDIDATES = {
    "chronos-2": ChronosCandidate(
        name="chronos-2",
        model_dir="chronos-2",
        revision="29ec3766d36d6f73f0696f85560a422f50e8498c",
        package_version="3.0.0",
        family="chronos-2",
        hash_key="models/chronos-2/model.safetensors",
    ),
    "chronos-3-small": ChronosCandidate(
        name="chronos-3-small",
        model_dir="chronos-3-small",
        revision="807c03969daac1d7048aa2af2b7dadcee11d4747",
        package_version="3.0.0",
        family="chronos-3",
        hash_key="models/chronos-3-small/model.safetensors",
    ),
    "chronos-3-base": ChronosCandidate(
        name="chronos-3-base",
        model_dir="chronos-3-base",
        revision="82143e8cca0640097599f53020829e66423e1f20",
        package_version="3.0.0",
        family="chronos-3",
        hash_key="models/chronos-3-base/model.safetensors",
    ),
    "chronos-3-large": ChronosCandidate(
        name="chronos-3-large",
        model_dir="chronos-3-large",
        revision="7145d9f8c5e26d06b13dd03a26cb3276e22be9f6",
        package_version="3.0.0",
        family="chronos-3",
        hash_key="models/chronos-3-large/model.safetensors",
    ),
}

ALLOWED_KRONOS_MODELS = frozenset(KRONOS_CANDIDATES)
ALLOWED_CHRONOS_MODELS = frozenset(CHRONOS_CANDIDATES)
