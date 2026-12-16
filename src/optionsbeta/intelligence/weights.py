"""Pinned local weight verification. Offline load only after explicit download."""

from __future__ import annotations

import hashlib
import shutil
from pathlib import Path

import yaml

from optionsbeta.intelligence.errors import ForecastUnavailable

ROOT = Path(__file__).resolve().parents[3]
PINS_PATH = ROOT / "config" / "forecast_pins.yaml"
FREE_SPACE_RESERVE_BYTES = 1_073_741_824


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_pins(path: Path = PINS_PATH) -> dict:
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise ForecastUnavailable("forecast pin file is invalid")
    return document


def pinned_weight_hashes() -> dict[str, str]:
    hashes = load_pins().get("sha256")
    if not isinstance(hashes, dict):
        raise ForecastUnavailable("forecast pin hashes missing")
    return {str(key): str(value) for key, value in hashes.items()}


def require_local_weights(root: Path | None = None) -> dict[str, Path]:
    """Fail closed unless every pinned file exists and matches its SHA-256."""
    pins = load_pins()
    base = root or ROOT
    if shutil.disk_usage(base).free < FREE_SPACE_RESERVE_BYTES:
        raise ForecastUnavailable("forecast load refused: free-space reserve would be breached")
    resolved: dict[str, Path] = {}
    hashes = pins.get("sha256")
    if not isinstance(hashes, dict) or not hashes:
        raise ForecastUnavailable("forecast pin hashes missing")
    for relative, expected in hashes.items():
        path = base / str(relative)
        if not path.is_file():
            raise ForecastUnavailable(f"missing pinned weight file: {relative}")
        actual = file_sha256(path)
        if actual != expected:
            raise ForecastUnavailable(f"weight hash mismatch: {relative}")
        resolved[str(relative)] = path
    directories = {
        "kronos_model": base / "models" / "kronos-mini",
        "kronos_tokenizer": base / "models" / "kronos-tokenizer-2k",
        "chronos_model": base / "models" / "chronos-2",
    }
    for key, directory in directories.items():
        if not directory.is_dir():
            raise ForecastUnavailable(f"missing pinned model directory: {key}")
    return directories
