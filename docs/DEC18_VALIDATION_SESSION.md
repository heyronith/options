# December 18, 2026 — authorized real-data validation session (prep)

Prepared with the audit 7820974049 correction at SHA `60757ca021020ae05cbd015bf770cc090bc59067`. **Not an authorization.** Do not authenticate, run preflight, or paper-trade until the owner issues a dated session authorization for the exact reviewed SHA and an independent review ACCEPT is on file.

## Objective

One authenticated Webull **read-only full-load preflight** on the reviewed AAPL monthly scope `dated_aapl_monthly_20261218`, with enough same-session warmup for 256 underlying M1 bars and ≥32 contiguous option M1 points per frozen contract, then measured 5/5 full-pipeline batches (latency, coverage, failure handling). No orders, no market-data persistence, no paid services, no financial-limit changes.

## Timing (America/New_York)

| Milestone | Clock | Why |
|---|---|---|
| Regular open | 09:30 ET | Same-session M1 bar clock starts |
| Start ingest (recommended) | ≤ 13:14 ET | 32 minutes before earliest context READY |
| Earliest underlying context READY | ~13:46 ET | 256 × 1-minute bars from open |
| Earliest option-series READY | ingest_start + 32 min | Contiguous per-contract M1 option points |
| Preflight compute / 5/5 batches | after READY | Measure p50/p95/p99/max wall latency |
| Authorization expiry | before 16:00 ET | Regular close; scope ends after Dec 18 |
| Hard stop | 16:00 ET | No overnight; no silent scope roll |

If independent review or owner authorization arrives too late for the 13:14 ET ingest start, either (a) accept `SESSION_INSUFFICIENT` NO-GO with measured counts, or (b) stop and request G5 for the next dated monthly. Do not weaken context or reuse prior-session bars.

## Prerequisites (offline)

1. Exact git SHA under independent activation review **ACCEPT** (`OPTIONSBETA_ACTIVATION_REVIEW_PATH`).
2. Clean git tree at that SHA (digest-bound readiness).
3. Frozen five-contract shortlist still valid for Dec 18 terms (`.local/shortlist.txt`). If IDs invalid: report evidence and request reviewed refresh — no auto-roll.
4. `.local/owner_attestation.txt` and `.local/verified_inputs.txt` (already prepared; no new licensing paperwork).
5. Local Kronos/Chronos weights available for weighted preflight.
6. Financial limits unchanged: simulated $100, 5%/5%, one pending/open, settled cash, long single-leg only, no overnight, live orders disabled.

## Session authorization template (owner fills; outside git)

```text
OPTIONSBETA_SESSION_AUTHORIZATION
session_id: webull-preflight-20261218-1
mode: read_only_preflight
scope: dated_aapl_monthly_20261218
expires_utc: 2026-12-18T20:59:00-06:00
owner_statement: authenticated read-only Webull full-load preflight on <EXACT_SHA>; routing disabled; no orders; no market persistence; measure warmup and 5/5 pipeline latency
```

Optional discovery-only (only if shortlist must be rebuilt under reviewed procedure):

```text
OPTIONSBETA_SESSION_AUTHORIZATION
session_id: webull-discovery-20261218-1
mode: read_only_discovery
scope: dated_aapl_monthly_20261218
expires_utc: 2026-12-18T20:59:00-06:00
owner_statement: read-only discovery aggregates only; no OMS; no market persistence; not readiness GO
```

## Operator commands (after authorization)

```bash
# Confirm SHA and clean tree
git rev-parse HEAD
git status --porcelain

export OPTIONSBETA_ACTIVATION_REVIEW_PATH="$PWD/.local/activation_review.txt"
export OPTIONSBETA_OWNER_ATTESTATION_PATH="$PWD/.local/owner_attestation.txt"
export OPTIONSBETA_VERIFIED_INPUTS_PATH="$PWD/.local/verified_inputs.txt"
export OPTIONSBETA_SHORTLIST_PATH="$PWD/.local/shortlist.txt"
export OPTIONSBETA_PREFLIGHT_REPORT_PATH="$PWD/.local/preflight_report.txt"
export OPTIONSBETA_SESSION_AUTHORIZATION_PATH="$PWD/.local/session_preflight.txt"
export OPTIONSBETA_RETENTION_MODE=no_market_data_retention

# Full-load read-only preflight (in-app verify_session approval expected)
uv run --locked --extra storage --extra forecast --extra pricing \
  python -m optionsbeta.operator preflight --authorize-read-only

# After success artifact only:
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator readiness
```

## Success / failure recording

**Success requires:** warmup `READY`; `risk_exercised`; 5/5 complete valid batches; `pipeline_ok`; digest-bound marker `.txt` with required fields; aggregates-only latency (p50/p95/p99/max), coverage, field-presence counts; `orders=false`, `market_persistence=false`, `live_routing=false`.

**NO-GO is valid** for `SESSION_INSUFFICIENT`, missing IV/aux, incomplete batches, stale/missing evidence, or latency causing honest freshness abstention. Failures write `.failed.json` only — never claim GO from discovery or a failed preflight.

**Do not:** merge PRs, enable paper_session, submit live orders, persist market series, or change risk caps without separate explicit authorization.

## Prior measured baseline (Dec 17 on `1b21a50`)

Discovery froze shortlist IDs `1044604142`, `1044605620`, `1044605958`, `1044606052`, `1044606927`. Full-load preflight on that SHA was **NO-GO** (`observed IV is missing`) before this correction. Dec 18 re-run must use the reviewed post-7820974049 SHA, not `1b21a50`.
