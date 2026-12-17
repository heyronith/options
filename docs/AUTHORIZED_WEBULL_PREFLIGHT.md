# Exact requirements for authorized Webull market-data validation and first paper session

Policy basis: [POLICY_AMENDMENT_7818703537.md](POLICY_AMENDMENT_7818703537.md). Owner confirmation is the project’s internal authorization for personal `no_market_data_retention` paper/preflight. It is not independent verification of Webull terms and not G1 evidence.

Licensing entitlement probes that cannot prove rights are stopped. Do not request licensing documents. Do not invent provider grants.

## Prerequisites (offline, before any authenticated Webull call)

1. Exact git SHA under independent activation review ACCEPT (`OPTIONSBETA_ACTIVATION_REVIEW_PATH`).
2. Dated scope `dated_aapl_monthly_20261218` (AAPL monthly 2026-12-18).
3. Frozen five-contract shortlist (`OPTIONSBETA_SHORTLIST_PATH`).
4. Verified fee/rate/dividend inputs (`OPTIONSBETA_VERIFIED_INPUTS_PATH`).
5. Owner attestation file (`OPTIONSBETA_OWNER_ATTESTATION_PATH`) with:

```text
OPTIONSBETA_OWNER_ATTESTATION
owner_statement: owner confirms applicable Webull licensing/processing/retention permissions for personal no-market-data-retention paper trading; declines document upload
policy_amendment: 7818703537
mode: no_market_data_retention
scope: dated_aapl_monthly_20261218
authorization_basis: owner_confirmed_webull_licensing_processing_retention
expires_utc: <UTC expiry before 2026-12-18 regular close>
```

6. Clean git tree for digest-bound preflight.
7. Financial limits unchanged: simulated $100, 5%/5%, one pending/open, settled cash, long single-leg only, no overnight, live orders disabled.

## Step 1 — Authenticated read-only full-load preflight

Authorize one session:

```text
OPTIONSBETA_SESSION_AUTHORIZATION
session_id: <unique>
mode: read_only_preflight
scope: dated_aapl_monthly_20261218
expires_utc: <UTC expiry before 2026-12-18 regular close>
owner_statement: authenticated read-only Webull full-load preflight; routing disabled; no orders; no market persistence
```

Command:

```bash
uv run --locked --extra storage --extra forecast --extra pricing \
  python -m optionsbeta.operator preflight --authorize-read-only
```

This authenticates, freezes/uses the five-contract shortlist, requires 256-context candles, runs contract-specific forecast/price/score with routing disabled, and writes:

- `OPTIONSBETA_PREFLIGHT_REPORT` (digest-bound: SHA, scope, session, shortlist/inputs/attestation/config digests, tree_clean)
- sibling `.full.json` detail (decision kind, context bars, routing_disabled)

No broker orders. No quote/bar/forecast-series persistence. No R2.

## Step 2 — First paper session (only if readiness is GO)

Separate authorization with `mode: paper_session` for the same dated scope. Internal paper simulation only. Live broker orders remain unreachable. Session mode/session-id are rechecked while connected.

```bash
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator readiness
# GO required before:
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator paper
```

## Explicitly out of scope

- live or broker order submission
- G1 real market-data persistence unlock
- automatic dated-scope roll past 2026-12-18
- licensing-document requests or entitlement probes as rights proof
- merge of PR #23 or PR #24 without separate owner authorization
- Phase 9 empirical evaluation
