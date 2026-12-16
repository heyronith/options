"""CPU/MPS selection. CUDA is unused. Explicit MPS requests fail closed."""

from __future__ import annotations

from optionsbeta.config import InferenceDevice
from optionsbeta.intelligence.errors import ForecastUnavailable


def mps_usable() -> bool:
    try:
        import torch
    except ImportError:
        return False
    backends = getattr(torch, "backends", None)
    mps = getattr(backends, "mps", None)
    if mps is None or not bool(mps.is_available()):
        return False
    try:
        tensor = torch.ones(1, device="mps")
        _ = (tensor + 1).cpu()
        return True
    except Exception:
        return False


def resolve_device(requested: InferenceDevice | str) -> str:
    name = requested.value if isinstance(requested, InferenceDevice) else str(requested)
    if name == InferenceDevice.CPU.value:
        return "cpu"
    if name == InferenceDevice.MPS.value:
        if not mps_usable():
            raise ForecastUnavailable("MPS requested but unavailable")
        return "mps"
    if name == InferenceDevice.AUTO.value:
        return "mps" if mps_usable() else "cpu"
    raise ForecastUnavailable(f"unsupported inference device: {name}")
