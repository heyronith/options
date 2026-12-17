# Exact requirements for authorized Webull preflight

This is the bounded authorization request after offline engineering for HOLD 7816206618. No licensing documents are requested. No orders. No market-data persistence. No R2.

## Step 1 — Metadata-only entitlement probe (request first)

Authorize exactly one read-only session with:

```text
OPTIONSBETA_SESSION_AUTHORIZATION
session_id: <unique>
mode: entitlement_metadata
scope: dated_aapl_monthly_20261218
expires_utc: <UTC expiry before 2026-12-18 regular close>
owner_statement: metadata-only entitlement probe; no quotes; no OMS; no persistence
```

Also require:

- independent activation review ACCEPT for the exact git SHA
- `OPTIONSBETA_ACTIVATION_REVIEW_PATH`
- output path `OPTIONSBETA_ENTITLEMENT_METADATA_PATH` (outside git)

Command:

```bash
uv run --locked --extra storage python -m optionsbeta.operator entitlement --authorize-metadata-only
```

This probe may authenticate and call Webull config/token metadata only. It must not sample quotes, books, bars, or OMS state and must not persist market data.

Pass condition: validated entitlement JSON establishes both:

- `non_display_processing: granted`
- `operational_record_retention: granted`

for no-market-data-retention scope, with `market_data_persistence` not granted.

If the provider exposes no relevant fields, the probe records `unavailable` and genuine paper remains NO-GO. Do not invent terms or request licensing documents.

## Step 2 — Market-data read-only preflight (only if Step 1 passes)

Authorize a separate session with `mode: read_only_preflight` for the same dated scope. Bind outside-git:

- frozen five-contract shortlist
- verified fee/rate/dividend inputs
- entitlement metadata report from Step 1
- independent review ACCEPT for the exact SHA
- clean git tree

Command:

```bash
uv run --locked --extra storage --extra forecast --extra pricing \
  python -m optionsbeta.operator preflight --authorize-read-only
```

The preflight must write `OPTIONSBETA_PREFLIGHT_REPORT` with:

- exact `git_head`
- dated scope
- session id
- `load_ok=true` and `health_ok=true` from measured data/clock/model readiness
- digests for shortlist, verified inputs, entitlement report, and config
- `tree_clean=true`

## Step 3 — Paper session (only if readiness is GO)

Separate `mode: paper_session` authorization. Internal paper simulation only. Live broker orders remain unreachable. No-market-data-retention remains the default: no quote/bar/derived persistence and no R2.

## Explicitly out of scope for these authorizations

- live or broker order submission
- G1 real market-data persistence unlock
- automatic dated-scope roll past 2026-12-18
- vendor outreach or licensing-document requests
- Phase 9 empirical evaluation
