"""Paper execution policy. LIMIT only; live routing stays forbidden."""

from __future__ import annotations

from optionsbeta.execution.paper_adapter import LiveRoutingForbidden, PaperAdapter


def require_paper_adapter(adapter: PaperAdapter, *, live_trading_enabled: bool) -> None:
    if live_trading_enabled:
        raise LiveRoutingForbidden("live trading is disabled")
    if adapter.submit_live.__func__ is not PaperAdapter.submit_live:
        raise LiveRoutingForbidden("adapter live path is not the paper adapter")
