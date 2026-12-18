"""Authorized continuous read-only preflight session (tracked).

Uses official WebullReadOnlySource.connect (in-app verify included) and
operator _preflight_on_source. No runtime monkey patches. Paper auth path is
distinct and must remain absent until separate owner authorization.
No orders, no market-data persistence, no merges.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _emit(payload: dict) -> None:
    print(json.dumps(payload, sort_keys=True, default=str), flush=True)


def main() -> int:
    os.chdir(ROOT)
    sys.path.insert(0, str(ROOT / "src"))

    from optionsbeta.activation.review import current_git_head, git_tree_clean
    from optionsbeta.activation.scope import SHORTLIST_SIZE
    from optionsbeta.config import load_config
    from optionsbeta.execution.real_source import SourceRejected, WebullReadOnlySource
    from optionsbeta.operator.__main__ import (
        _await_paper_authorization,
        _preflight_gates,
        _preflight_on_source,
        _warm_models_or_fail,
        _warmup_progress,
    )

    if not git_tree_clean():
        _emit({"status": "NO-GO", "reason": "git tree is not clean"})
        return 2

    auth, inputs, shortlist = _preflight_gates()
    if len(shortlist) != SHORTLIST_SIZE:
        _emit(
            {
                "status": "NO-GO",
                "reason": f"frozen shortlist must contain {SHORTLIST_SIZE} contracts",
                "shortlist": list(shortlist),
            }
        )
        return 2
    if "1044606927" in shortlist:
        _emit(
            {
                "status": "NO-GO",
                "reason": "illiquid contract 1044606927 must remain excluded from the frozen shortlist",
            }
        )
        return 2

    config = load_config("config/system.yaml")
    forecasting = config.forecasting.model_copy(update={"enabled": True})
    head = current_git_head()
    _emit(
        {
            "status": "STARTING",
            "phase": "models",
            "shortlist_count": len(shortlist),
            "shortlist": list(shortlist),
            "git_head": head,
            "shortlist_size_required": SHORTLIST_SIZE,
        }
    )
    kronos, chronos = _warm_models_or_fail(forecasting)

    paper_path = os.environ.get("OPTIONSBETA_PAPER_AUTHORIZATION_PATH") or str(
        ROOT / ".local/session_paper_20261218.txt"
    )
    source = WebullReadOnlySource(
        authorization_path=os.environ.get("OPTIONSBETA_SESSION_AUTHORIZATION_PATH"),
        clock_domain_id="real-operator",
        context_bars=256,
        shortlist=shortlist,
    )
    try:
        source.connect(mode="read_only_preflight")
        _emit(
            {
                "status": "connected",
                "authenticated": bool(source.authenticated),
                "models_warm": True,
                "bootstrap": None
                if source.bootstrap_coverage is None
                else {
                    "context": getattr(source.bootstrap_coverage, "context", None),
                    "received": getattr(source.bootstrap_coverage, "received", None),
                    "prior_session": getattr(source.bootstrap_coverage, "prior_session", None),
                    "missing": getattr(source.bootstrap_coverage, "missing", None),
                    "failure": None
                    if source.bootstrap_coverage.failure is None
                    else str(source.bootstrap_coverage.failure),
                },
            }
        )
        payload = _preflight_on_source(
            source,
            auth=auth,
            inputs=inputs,
            shortlist=shortlist,
            config=config,
            forecasting=forecasting,
            kronos=kronos,
            chronos=chronos,
            on_warmup=_warmup_progress(),
        )
        _emit({"phase": "preflight_complete", **payload})
        result_path = ROOT / ".local/session_20261218_preflight_result.json"
        result_path.parent.mkdir(parents=True, exist_ok=True)
        result_path.write_text(json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")

        _emit(
            {
                "status": "preflighted_awaiting_paper",
                "paper_path": paper_path,
                "orders_enabled": False,
                "note": "paper authorization file must remain absent until separate owner authorization",
            }
        )
        try:
            paper = _await_paper_authorization(
                source,
                paper_path=paper_path,
                forecasting=forecasting,
                poll_s=5.0,
            )
        except SourceRejected as exc:
            _emit(
                {
                    "status": "session_ended",
                    "reason": str(exc),
                    "live_routing": False,
                    "orders": False,
                    "paper_started": False,
                }
            )
            return 0
        _emit(
            {
                "status": "paper_auth_observed_not_started",
                "reason": "paper authorization appeared but this runner never starts paper",
                "session_id": getattr(paper, "session_id", None),
                "live_routing": False,
                "orders": False,
            }
        )
        return 0
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else 2
    except Exception as exc:
        _emit({"status": "NO-GO", "reason": str(exc), "live_routing": False, "orders": False})
        return 2
    finally:
        try:
            source.disconnect()
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
