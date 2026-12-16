"""Pinned local weight verification. Offline load only after explicit download."""

from __future__ import annotations

import hashlib
import shutil
from pathlib import Path

import yaml

from optionsbeta.intelligence.candidates import CHRONOS_CANDIDATES, KRONOS_CANDIDATES
from optionsbeta.intelligence.errors import ForecastUnavailable

ROOT = Path(__file__).resolve().parents[3]
PINS_PATH = ROOT / "config" / "forecast_pins.yaml"
FREE_SPACE_RESERVE_BYTES = 1_073_741_824
DOWNLOAD_OVERHEAD_BYTES = 512 * 1024 * 1024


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


def disk_preflight(root: Path, needed_bytes: int) -> None:
    free = shutil.disk_usage(root).free
    if free < needed_bytes + DOWNLOAD_OVERHEAD_BYTES + FREE_SPACE_RESERVE_BYTES:
        raise ForecastUnavailable(
            "forecast download refused: free-space reserve would be breached"
        )


def require_hashed_files(root: Path, relatives: tuple[str, ...]) -> dict[str, Path]:
    hashes = pinned_weight_hashes()
    resolved: dict[str, Path] = {}
    for relative in relatives:
        expected = hashes.get(relative)
        if expected is None:
            raise ForecastUnavailable(f"missing pinned hash: {relative}")
        path = root / relative
        if not path.is_file():
            raise ForecastUnavailable(f"missing pinned weight file: {relative}")
        actual = file_sha256(path)
        if actual != expected:
            raise ForecastUnavailable(f"weight hash mismatch: {relative}")
        resolved[relative] = path
    return resolved


def require_local_weights(
    root: Path | None = None,
    *,
    kronos_model: str | None = None,
    chronos_model: str | None = None,
) -> dict[str, Path]:
    """Fail closed unless the requested pinned files exist and match SHA-256."""
    base = root or ROOT
    if shutil.disk_usage(base).free < FREE_SPACE_RESERVE_BYTES:
        raise ForecastUnavailable("forecast load refused: free-space reserve would be breached")
    relatives: list[str] = []
    directories: dict[str, Path] = {}
    if kronos_model is not None:
        candidate = KRONOS_CANDIDATES.get(kronos_model)
        if candidate is None:
            raise ForecastUnavailable("unsupported Kronos candidate")
        directories["kronos_model"] = base / "models" / candidate.model_dir
        directories["kronos_tokenizer"] = base / "models" / candidate.tokenizer_dir
        relatives.extend(
            [
                f"models/{candidate.model_dir}/config.json",
                candidate.model_hash_key,
                f"models/{candidate.tokenizer_dir}/config.json",
                candidate.tokenizer_hash_key,
            ]
        )
    if chronos_model is not None:
        candidate = CHRONOS_CANDIDATES.get(chronos_model)
        if candidate is None:
            raise ForecastUnavailable("unsupported Chronos candidate")
        directories["chronos_model"] = base / "models" / candidate.model_dir
        relatives.extend(
            [
                f"models/{candidate.model_dir}/config.json",
                candidate.hash_key,
            ]
        )
    if kronos_model is None and chronos_model is None:
        return require_local_weights(base, kronos_model="Kronos-mini", chronos_model="chronos-2")
    require_hashed_files(base, tuple(relatives))
    for key, directory in directories.items():
        if not directory.is_dir():
            raise ForecastUnavailable(f"missing pinned model directory: {key}")
    return directories
