# Monday December 21, 2026 — Central-time operational plan

Target: paper readiness after independently reviewed SHA acceptance. No automatic trading. No reuse of Friday Dec 18 auth/shortlist/marker.

## Clock (America/Chicago)

| Local CT | UTC | Action |
|----------|-----|--------|
| 08:00 | 14:00Z | Start continuous operator session (dashboard from STARTING) |
| 08:30 | 14:30Z | Regular open (America/New_York 09:30) |
| ~09:02 | ~15:02Z | Earliest option READY only if 32 contiguous same-session IV∩mid points exist |
| ≤14:50 | ≤20:50Z | Graceful stop / reconcile; authorization deadline no later than this |

## Scope (reviewed rule)

- Scope id: `aapl_rule_v1_0_14_dte`
- Rule revision: `AAPL-RULE-V1-0-14-DTE-20261219`
- AAPL CALL/PUT, standard American physical ×100, **0–14 calendar DTE** inclusive
- Max **5** monitored contracts; min **1** ready for entry; zero → abstain
- Preflight: **5** distinct valid full-pipeline cycles (independent of membership size)

## Before starting

- Use the independently accepted functional SHA. Confirm `git status --short` is empty and `git rev-parse HEAD` matches that SHA.
- Use new Monday files. Do not reuse Friday 2026-12-18 authorization, shortlist, screened marker, preflight report, or session output that remains under ignored `.local/`.
- The activation review must name the exact accepted SHA.
- Verified inputs must carry the fee, rate, and dividend provenance for this session.
- Local Webull authentication is a separate owner authorization for each attempt. This runbook does not grant it.
- One operator process owns the dashboard, source, and paper owner.

## Discovery authorization

Discovery uses its own authorization file with `mode: read_only_discovery`.

```text
OPTIONSBETA_SESSION_AUTHORIZATION
session_id: <unique-monday-id>
mode: read_only_discovery
scope: aapl_rule_v1_0_14_dte
expires_utc: 2026-12-21T20:50:00Z
owner_statement: authenticated read-only Webull discovery; routing disabled; no orders; no market persistence
```

```bash
export OPTIONSBETA_SESSION_AUTHORIZATION_PATH=.local/session_discovery_20261221.txt
export OPTIONSBETA_SHORTLIST_PATH=.local/shortlist_20261221.txt
export OPTIONSBETA_VERIFIED_INPUTS_PATH=.local/verified_inputs_20261221.txt
export OPTIONSBETA_ACTIVATION_REVIEW_PATH=.local/activation_review_20261221.txt

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator discover --authorize-read-only
```

Discovery waits for actual option BBOs and freezes only screened membership. The screened marker is JSON and binds the session id, session date, rule scope, rule revision, and membership digest. A plain `screened` marker or a marker from another date is ignored. Discovery may need the market to be open before eligible quotes exist. Probe quotes are used for screening and are not entry candidates. Bounded probes cover a limited set of strikes and expiries; they do not establish full-chain optimality.

## Continuous session entrypoint

```bash
# Distinct auth files; same session_id across preflight→paper handoff
export OPTIONSBETA_SESSION_AUTHORIZATION_PATH=.local/session_preflight_20261221.txt
export OPTIONSBETA_PAPER_AUTHORIZATION_PATH=.local/session_paper_20261221.txt
export OPTIONSBETA_SHORTLIST_PATH=.local/shortlist_20261221.txt
export OPTIONSBETA_OWNER_ATTESTATION_PATH=.local/owner_attestation_20261221.txt
export OPTIONSBETA_VERIFIED_INPUTS_PATH=.local/verified_inputs_20261221.txt
export OPTIONSBETA_ACTIVATION_REVIEW_PATH=.local/activation_review_20261221.txt
export OPTIONSBETA_PREFLIGHT_REPORT_PATH=.local/preflight_report_20261221.txt

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator session --authorize-read-only \
  --paper-authorization "$OPTIONSBETA_PAPER_AUTHORIZATION_PATH"
```

The dashboard is served on loopback at `http://127.0.0.1:8787` from the STARTING phase. Check `/api/snapshot` for phase, heartbeat, per-contract IV and mid counts, rejection reasons, source and model health, and preflight and authorization status. Ledger values remain unknown until the authoritative owner attaches.

The continuous session starts under `read_only_preflight`. Paper authorization is read from the separate paper path and must use the same session id. If membership changes after preflight, the session revalidates preflight under the read-only authorization before paper handoff. Paper authorization does not start trading. Entries require an explicit dashboard `trading_start`.

## Routing-disabled capacity diagnostic

After discovery has frozen Monday membership, the diagnostic uses the same read-only preflight authorization, production source, and production full-load computation. It measures deterministic prefixes of the ready eligible contracts for candidate counts 1 through 5. It records failed and slow batches and continues sampling. It does not write a preflight success report, start paper trading, or submit orders. Its result is diagnostic evidence and is not a preflight GO.

```bash
export OPTIONSBETA_SESSION_AUTHORIZATION_PATH=.local/session_preflight_20261221.txt
export OPTIONSBETA_SHORTLIST_PATH=.local/shortlist_20261221.txt
export OPTIONSBETA_OWNER_ATTESTATION_PATH=.local/owner_attestation_20261221.txt
export OPTIONSBETA_VERIFIED_INPUTS_PATH=.local/verified_inputs_20261221.txt
export OPTIONSBETA_ACTIVATION_REVIEW_PATH=.local/activation_review_20261221.txt

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator diagnose --authorize-read-only --rounds 5
```

Warmup progress is printed as `diagnostic_warmup`, including warmup state, underlying bar count, per-contract option-point counts, and reasons. Each measured batch is printed as `diagnostic_batch`, with candidate count, selected contract IDs, stage latency, wall latency, request age, book request age, series identity checks, and rejection reasons. If warmup reaches the deadline, the final result includes the last warmup state and the reason `session deadline reached during warmup`.

The amount proxy is enabled in `config/system.yaml`, configuration version 2. A supplied candle amount is preserved. A missing amount uses OHLC4 × volume and is labeled `adapter_proxy_volume_times_mean_ohlc`.

The copied verified-input file `.local/verified_inputs_20261221.txt` has a header that refers to dated AAPL monthly 2026-12-18. That header does not establish that the fee, rate, and dividend inputs apply to Monday. Confirm their applicability before the read-only session.

This diagnostic requires separate owner authorization before Webull authentication.

## Deadline and shutdown

The effective deadline is the earlier of the approved read-only and paper authorization expiries and the Monday hard cap `2026-12-21T20:50:00Z` (`14:50 CT`). Graceful stop is requested at least five minutes before that deadline. The stop acknowledgement is checked; a rejected or timed-out stop is retried and then escalated to emergency stop. An open position or nonterminal order at shutdown is reported as unresolved exposure. It is not reported as liquidated.

Later sessions require separately scoped review and authorization. Their deadline follows their own approved authorization expiry.

Do **not** use the deprecated read-only-only runner for the continuous session; it only delegates to the operator.

## Authorization templates (do not reuse Friday files)

```text
OPTIONSBETA_SESSION_AUTHORIZATION
session_id: <unique-monday-id>
mode: read_only_preflight
scope: aapl_rule_v1_0_14_dte
expires_utc: 2026-12-21T20:50:00Z
owner_statement: authenticated read-only Webull full-load preflight; routing disabled; no orders; no market persistence
```

```text
OPTIONSBETA_SESSION_AUTHORIZATION
session_id: <same-unique-monday-id>
mode: paper_session
scope: aapl_rule_v1_0_14_dte
expires_utc: 2026-12-21T20:50:00Z
owner_statement: paper session authorized after accepted real-data preflight; simulated routing only; no live broker orders
```

## Gate sequence

1. Independent review ACCEPT of the functional SHA
2. Fresh discovery/screening freeze (1–5 IDs) under Monday calendar — not Friday shortlist
3. Record chain and quote evidence as aggregate counts: discovered contracts, screened membership, probe coverage, and readiness. Do not persist raw quotes.
4. Read-only preflight to READY + 5/5 distinct sustained batches
5. Separate owner paper authorization (same session_id), granted independently after accepted preflight
6. Explicit dashboard `trading_start` — never automatic on auth file appearance
7. Graceful stop / reconcile before deadline

Earliest option readiness is 09:02 CT only when 32 valid contiguous live same-session IV and observed-mid minutes exist after the 08:30 CT open. Readiness and fills are not promised. Retention remains transient in memory, with only the minimal paper operational ledger.

## Fail closed / NO-GO

If blockers persist (auth, models, incomplete BBO/IV, SESSION_INSUFFICIENT after known shortfall, unclean tree, digest mismatch), report NO-GO and do not force trading. No fills is a valid outcome.
