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

## Operator entrypoint

```bash
# Distinct auth files; same session_id across preflight→paper handoff
export OPTIONSBETA_SESSION_AUTHORIZATION_PATH=.local/session_preflight_20261221.txt
export OPTIONSBETA_PAPER_AUTHORIZATION_PATH=.local/session_paper_20261221.txt
export OPTIONSBETA_SHORTLIST_PATH=.local/shortlist.txt
export OPTIONSBETA_OWNER_ATTESTATION_PATH=.local/owner_attestation.txt
export OPTIONSBETA_VERIFIED_INPUTS_PATH=.local/verified_inputs.txt
export OPTIONSBETA_ACTIVATION_REVIEW_PATH=.local/activation_review.txt

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator session --authorize-read-only \
  --paper-authorization "$OPTIONSBETA_PAPER_AUTHORIZATION_PATH"
```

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
3. Read-only preflight to READY + 5/5 sustained batches
4. Separate owner paper authorization (same session_id)
5. Explicit dashboard `trading_start` — never automatic on auth file appearance
6. Graceful stop / reconcile before deadline

## Fail closed / NO-GO

If blockers persist (auth, models, incomplete BBO/IV, SESSION_INSUFFICIENT after known shortfall, unclean tree, digest mismatch), report NO-GO and do not force trading. No fills is a valid outcome.
