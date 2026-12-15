"""Phase 3 synthetic storage foundation (offline; default-deny for real data)."""

from __future__ import annotations

from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence

__all__ = ["Provenance", "RightsDenied", "RightsFence", "make_fence"]
