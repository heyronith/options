# December 18, 2026 — full-session paper-trading preparation

Prepared on the post-`60757ca` paper-prep correction. **Not an authorization to authenticate, trade, or merge.** Independent review ACCEPT of the exact submitted SHA plus dated owner session authorizations are required before any Webull connect or paper routing.

## Architecture changes for tomorrow

| Area | Behavior |
|---|---|
| Underlying context | Session-aware historical M1 RTH bootstrap (≥256 bars via Webull stock bars before open). Overnight/weekend gaps only at verified session close→next open. Live refresh appends today's bars. |
| Option IV / mid | Webull option history is **trade OHLCV only** — no historical IV or bid/ask mid. Retain **≥32 contiguous live minutes** after the open. Never substitute trade closes for observed mids. |
| Paper risk (paper only) | $100 simulated equity; **50%** max risk/trade and daily loss ⇒ **$50** all-in ceiling; 1 pending/open; settled cash; no leverage/overnight/shorts. Full premium+fees must fit. |
| Lifecycle | `operator session --authorize-read-only`: one process STARTING→WARMING_UP→READY→in-process preflight→await paper auth→`rebind_authorization`→owner+dashboard without clearing models or RAM market context. Orders stay disabled until dashboard `trading_start` after paper auth. |
| Dashboard | Connection/source health, warmup, capital/reserved/limits, last decision+reasons, latency p50/p95, positions/orders/PnL, field-presence aggregates. |

## Timing (America/New_York)

| Milestone | Clock | Notes |
|---|---|---|
| Pre-open connect + hist bootstrap + model warm | before 09:30 ET | Underlying can become context-ready from history |
| Regular open / option ingest | 09:30 ET | Live option IV/mid series start |
| Earliest option READY | ≥ 10:02 ET | 32 contiguous live M1 option points |
| In-process read-only preflight | after READY | 5/5 batches; keep RAM context |
| Paper auth + rebind | after preflight success + review ACCEPT | Same process; no model reload |
| Hard stop | 16:00 ET | No overnight; scope expiry day |

If contracts in the frozen shortlist are no longer eligible at open: fail closed, report evidence, request reviewed refresh — **no auto-roll**.

## Prerequisites

1. Exact git SHA under independent activation review **ACCEPT**
2. Clean git tree at that SHA
3. Frozen shortlist still valid for `dated_aapl_monthly_20261218`
4. `.local/owner_attestation.txt`, `.local/verified_inputs.txt`
5. Local Kronos/Chronos weights
6. Paper risk config at 50%/50%/$50 (committed `system.yaml` + `HARD_RISK_PCT`)

## Authorization templates (owner fills; outside git)

**Phase A — continuous session / preflight (start before open):**

```text
OPTIONSBETA_SESSION_AUTHORIZATION
session_id: webull-session-20261218-1
mode: read_only_preflight
scope: dated_aapl_monthly_20261218
expires_utc: 2026-12-18T20:59:00-06:00
owner_statement: continuous read-only session on 02dfe281405dca908803589b7ac59da8b698a1bd; hist bootstrap + live ingest; in-process preflight; no orders; no market persistence
```

**Phase B — promote to paper (same process; rewrite or replace auth file):**

```text
OPTIONSBETA_SESSION_AUTHORIZATION
session_id: webull-session-20261218-1
mode: paper_session
scope: dated_aapl_monthly_20261218
expires_utc: 2026-12-18T20:59:00-06:00
owner_statement: paper_session on 02dfe281405dca908803589b7ac59da8b698a1bd after successful in-process preflight; simulated routing only; no live orders; no market persistence
```

## Operator commands

```bash
git rev-parse HEAD && git status --porcelain   # must be clean reviewed SHA

export OPTIONSBETA_ACTIVATION_REVIEW_PATH="$PWD/.local/activation_review.txt"
export OPTIONSBETA_OWNER_ATTESTATION_PATH="$PWD/.local/owner_attestation.txt"
export OPTIONSBETA_VERIFIED_INPUTS_PATH="$PWD/.local/verified_inputs.txt"
export OPTIONSBETA_SHORTLIST_PATH="$PWD/.local/shortlist.txt"
export OPTIONSBETA_PREFLIGHT_REPORT_PATH="$PWD/.local/preflight_report.txt"
export OPTIONSBETA_SESSION_AUTHORIZATION_PATH="$PWD/.local/session_auth.txt"
export OPTIONSBETA_RETENTION_MODE=no_market_data_retention
export OPTIONSBETA_FORECAST_WEIGHTS=1
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1

# One process: bootstrap → warm → READY → preflight → await paper auth → dashboard
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator session --authorize-read-only
```

After Phase B auth is in place and readiness is GO, use the dashboard `trading_start` for entries. `operator stop` / `emergency` / `recover` / `report` remain available over IPC.

Legacy split commands (`preflight` then `paper`) still exist but **discard** RAM option context between processes; prefer `session` for tomorrow.

## Success / failure

**Success:** warmup READY; risk_exercised; 5/5 `pipeline_ok`; digest-bound marker; paper rebind without restart; dashboard shows genuine runtime fields; `orders` live submission false; no market persistence.

**Valid NO-GO:** missing hist bars, incomplete option warmup, stale data, freshness abstention, ineligible shortlist, unclean tree at handoff.

## Out of scope without separate auth

Authenticate before review ACCEPT; merge PR #23/#24; live-money orders; G1 persistence; paid services; multi-ticker screening; fabricated data; relaxing freshness; weakening settled-cash / single-position / no-overnight invariants.
