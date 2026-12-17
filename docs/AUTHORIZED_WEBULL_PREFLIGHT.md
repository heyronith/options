# Exact requirements for authorized Webull market-data validation and first paper session

Policy basis: [POLICY_AMENDMENT_7818703537.md](POLICY_AMENDMENT_7818703537.md). Owner confirmation is the project’s internal authorization for personal `no_market_data_retention` paper/preflight. It is not independent verification of Webull terms and not G1 evidence.

Licensing entitlement probes that cannot prove rights are stopped. Do not request licensing documents. Do not invent provider grants.

Review hold corrected under comment 7819275429: preflight success requires both models, five complete per-contract forecast/pricing outputs, paired end-clock scoring, content digests, and no success artifact on failure.

## Local artifacts already prepared outside git

Created from the owner’s prior confirmation (do not re-request paperwork):

| Path | Purpose |
|------|---------|
| `.local/owner_attestation.txt` | Owner attestation under amendment 7818703537 |
| `.local/verified_inputs.txt` | Verified fee/rate/dividend inputs for paper simulation |

Optional env overrides: `OPTIONSBETA_OWNER_ATTESTATION_PATH`, `OPTIONSBETA_VERIFIED_INPUTS_PATH`. Defaults resolve to the `.local` files when present.

## Prerequisites (offline, before authenticated Webull)

1. Exact git SHA under independent activation review ACCEPT (`OPTIONSBETA_ACTIVATION_REVIEW_PATH`).
2. Dated scope `dated_aapl_monthly_20261218` (AAPL monthly 2026-12-18). If that expiry is past regular close, **stop** — obtain independent G5 review for the next dated monthly. No silent roll.
3. Frozen five-contract shortlist (`OPTIONSBETA_SHORTLIST_PATH`, default `.local/shortlist.txt`) — discover first if absent.
4. Verified inputs (see above).
5. Owner attestation (see above).
6. Clean git tree for digest-bound preflight/readiness.
7. Financial limits unchanged: simulated $100, 5%/5%, one pending/open, settled cash, long single-leg only, no overnight, live orders disabled.

## Step 0 — Bounded discovery only (optional; not GO)

If no frozen shortlist exists, authorize:

```text
OPTIONSBETA_SESSION_AUTHORIZATION
session_id: <unique>
mode: read_only_discovery
scope: dated_aapl_monthly_20261218
expires_utc: <UTC expiry before 2026-12-18 regular close>
owner_statement: read-only discovery aggregates only; no OMS; no market persistence; not readiness GO
```

```bash
uv run --locked --extra storage python -m optionsbeta.operator discover --authorize-read-only
```

Preserves an existing frozen shortlist identity. Discovery output is **not** readiness GO and is **not** full-load preflight success.

## Step 1 — Authenticated read-only full-load preflight

Requires a preexisting frozen five-contract shortlist. Authorize:

```text
OPTIONSBETA_SESSION_AUTHORIZATION
session_id: <unique>
mode: read_only_preflight
scope: dated_aapl_monthly_20261218
expires_utc: <UTC expiry before 2026-12-18 regular close>
owner_statement: authenticated read-only Webull full-load preflight; routing disabled; no orders; no market persistence
```

```bash
uv run --locked --extra storage --extra forecast --extra pricing \
  python -m optionsbeta.operator preflight --authorize-read-only
```

Strict success criteria:

- Warm Kronos **and** Chronos before sampling current frames
- 256-context candles and observational coverage of all five frozen contracts
- Complete healthy per-contract forecast/pricing for all five (not one-contract readiness)
- Score at a paired end clock after compute; routing disabled; independent risk (flat book)
- Legitimate `NO_TRADE` or `RESEARCH_PAPER_CANDIDATE` after complete marks; `ABSTAIN` / missing evidence is failure
- Digests hash **actual file content** (attestation, inputs, shortlist, config) plus clean SHA
- Success report written only on success; failures write `.failed.json` and remove success artifacts
- Measured compute/score/wall latency recorded in `.full.json`

## Step 2 — First paper session (only if readiness is GO)

Separate `mode: paper_session` authorization. Readiness re-compares current digests, clean tree, attestation, and preflight flags before GO.

## Explicitly out of scope

- live or broker order submission
- G1 real market-data persistence unlock
- automatic dated-scope roll past 2026-12-18
- licensing-document requests or entitlement probes as rights proof
- treating discovery or failed preflight as GO
- merge of PR #23 or PR #24 without separate owner authorization
