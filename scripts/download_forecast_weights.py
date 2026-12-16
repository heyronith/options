#!/usr/bin/env python3
"""Explicit pinned forecast-weight download. Never runs implicitly."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
from pathlib import Path

from huggingface_hub import snapshot_download

ROOT = Path(__file__).resolve().parents[1]
MODELS = ROOT / "models"
sys.path.insert(0, str(ROOT / "src"))

from optionsbeta.intelligence.weights import (  # noqa: E402
    DOWNLOAD_OVERHEAD_BYTES,
    FREE_SPACE_RESERVE_BYTES,
    disk_preflight,
)

PINS = (
    {
        "repo_id": "NeoQuasar/Kronos-mini",
        "revision": "f4e68697d9d5aed55cef5c96aabc3376bcad9f81",
        "local_dir": MODELS / "kronos-mini",
        "license": "MIT",
        "expected_safetensors_bytes": 16_440_776,
    },
    {
        "repo_id": "NeoQuasar/Kronos-Tokenizer-2k",
        "revision": "26966d0035065a0cae0ebad7af8ece35bc1fb51c",
        "local_dir": MODELS / "kronos-tokenizer-2k",
        "license": "MIT",
        "expected_safetensors_bytes": 1,
    },
    {
        "repo_id": "amazon/chronos-2",
        "revision": "29ec3766d36d6f73f0696f85560a422f50e8498c",
        "local_dir": MODELS / "chronos-2",
        "license": "Apache-2.0",
        "expected_safetensors_bytes": 477_930_472,
    },
    {
        "repo_id": "NeoQuasar/Kronos-small",
        "revision": "901c26c1332695a2a8f243eb2f37243a37bea320",
        "local_dir": MODELS / "kronos-small",
        "license": "MIT",
        "expected_safetensors_bytes": 98_980_656,
    },
    {
        "repo_id": "NeoQuasar/Kronos-base",
        "revision": "2b554741eca47781b64468546e77fef3e85130e6",
        "local_dir": MODELS / "kronos-base",
        "license": "MIT",
        "expected_safetensors_bytes": 409_264_008,
    },
    {
        "repo_id": "NeoQuasar/Kronos-Tokenizer-base",
        "revision": "0e0117387f39004a9016484a186a908917e22426",
        "local_dir": MODELS / "kronos-tokenizer-base",
        "license": "MIT",
        "expected_safetensors_bytes": 15_842_368,
    },
    {
        "repo_id": "amazon/chronos-3-small",
        "revision": "807c03969daac1d7048aa2af2b7dadcee11d4747",
        "local_dir": MODELS / "chronos-3-small",
        "license": "Apache-2.0",
        "expected_safetensors_bytes": 311_325_628,
    },
    {
        "repo_id": "amazon/chronos-3-base",
        "revision": "82143e8cca0640097599f53020829e66423e1f20",
        "local_dir": MODELS / "chronos-3-base",
        "license": "Apache-2.0",
        "expected_safetensors_bytes": 946_782_092,
    },
    {
        "repo_id": "amazon/chronos-3-large",
        "revision": "7145d9f8c5e26d06b13dd03a26cb3276e22be9f6",
        "local_dir": MODELS / "chronos-3-large",
        "license": "Apache-2.0",
        "expected_safetensors_bytes": 3_015_053_300,
    },
)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def snapshot_hashes(directory: Path) -> dict[str, str]:
    hashes: dict[str, str] = {}
    for path in sorted(p for p in directory.rglob("*") if p.is_file()):
        relative = path.relative_to(directory).as_posix()
        if relative.startswith(".") or "/." in relative:
            continue
        hashes[relative] = file_sha256(path)
    return hashes


def already_present(local_dir: Path) -> bool:
    weights = local_dir / "model.safetensors"
    config = local_dir / "config.json"
    return weights.is_file() and config.is_file()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--authorize-download",
        action="store_true",
        help="Required. Downloads only the pinned public revisions into gitignored models/.",
    )
    parser.add_argument(
        "--candidates",
        default="all",
        help="Comma-separated local dir names, or all.",
    )
    args = parser.parse_args()
    if not args.authorize_download:
        raise SystemExit("refusing download without --authorize-download")
    if os.environ.get("OPTIONSBETA_FORECAST_DOWNLOAD") != "1":
        raise SystemExit("refusing download unless OPTIONSBETA_FORECAST_DOWNLOAD=1")

    wanted = None if args.candidates == "all" else {item.strip() for item in args.candidates.split(",")}
    MODELS.mkdir(parents=True, exist_ok=True)
    records = []
    for pin in PINS:
        local_dir = Path(pin["local_dir"])
        if wanted is not None and local_dir.name not in wanted:
            continue
        needed = int(pin["expected_safetensors_bytes"])
        if already_present(local_dir):
            needed = 0
        free_before = shutil.disk_usage(ROOT).free
        disk_preflight(ROOT, needed)
        if not already_present(local_dir):
            snapshot_download(
                repo_id=str(pin["repo_id"]),
                revision=str(pin["revision"]),
                local_dir=str(local_dir),
            )
        free_after = shutil.disk_usage(ROOT).free
        if free_after < FREE_SPACE_RESERVE_BYTES:
            raise SystemExit("download breached the 1 GiB free-space reserve")
        records.append(
            {
                "repo_id": pin["repo_id"],
                "revision": pin["revision"],
                "license": pin["license"],
                "local_dir": local_dir.relative_to(ROOT).as_posix(),
                "free_before_bytes": free_before,
                "free_after_bytes": free_after,
                "overhead_budget_bytes": DOWNLOAD_OVERHEAD_BYTES,
                "files": snapshot_hashes(local_dir),
            }
        )

    manifest = {
        "synthetic_engineering_only": True,
        "hidden_download": False,
        "offline_load_required": True,
        "text_extra": False,
        "artifacts": records,
    }
    out = MODELS / "forecast_weights.json"
    out.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"wrote {out.relative_to(ROOT)} ({len(records)} pinned snapshots)")


if __name__ == "__main__":
    main()
