#!/usr/bin/env python3
"""Explicit pinned forecast-weight download. Never runs implicitly."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path

from huggingface_hub import snapshot_download

ROOT = Path(__file__).resolve().parents[1]
MODELS = ROOT / "models"

PINS = (
    {
        "repo_id": "NeoQuasar/Kronos-mini",
        "revision": "f4e68697d9d5aed55cef5c96aabc3376bcad9f81",
        "local_dir": MODELS / "kronos-mini",
        "license": "MIT",
    },
    {
        "repo_id": "NeoQuasar/Kronos-Tokenizer-2k",
        "revision": "26966d0035065a0cae0ebad7af8ece35bc1fb51c",
        "local_dir": MODELS / "kronos-tokenizer-2k",
        "license": "MIT",
    },
    {
        "repo_id": "amazon/chronos-2",
        "revision": "29ec3766d36d6f73f0696f85560a422f50e8498c",
        "local_dir": MODELS / "chronos-2",
        "license": "Apache-2.0",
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--authorize-download",
        action="store_true",
        help="Required. Downloads only the pinned public revisions into gitignored models/.",
    )
    args = parser.parse_args()
    if not args.authorize_download:
        raise SystemExit("refusing download without --authorize-download")
    if os.environ.get("OPTIONSBETA_FORECAST_DOWNLOAD") != "1":
        raise SystemExit("refusing download unless OPTIONSBETA_FORECAST_DOWNLOAD=1")

    MODELS.mkdir(parents=True, exist_ok=True)
    records = []
    for pin in PINS:
        local_dir = Path(pin["local_dir"])
        snapshot_download(
            repo_id=str(pin["repo_id"]),
            revision=str(pin["revision"]),
            local_dir=str(local_dir),
        )
        records.append(
            {
                "repo_id": pin["repo_id"],
                "revision": pin["revision"],
                "license": pin["license"],
                "local_dir": local_dir.relative_to(ROOT).as_posix(),
                "files": snapshot_hashes(local_dir),
            }
        )

    manifest = {
        "synthetic_engineering_only": True,
        "hidden_download": False,
        "offline_load_required": True,
        "artifacts": records,
    }
    out = MODELS / "forecast_weights.json"
    out.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"wrote {out.relative_to(ROOT)} ({len(records)} pinned snapshots)")


if __name__ == "__main__":
    main()
