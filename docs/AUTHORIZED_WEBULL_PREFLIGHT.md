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
- Score at a paired end clock after compute; routing disabled. Scoring assumes a flat book (`risk_scored_with_flat_book_assumption`); that is **not** a risk exercise
- Separate routing-disabled risk/OMS diagnostic (`risk_exercised`) on labeled gated test-double books in a throwaway store: one approved entry plus stale-health, identity-mismatch, trade-cap, and second-position rejections. It is not paper authorization and not market evidence
- **5/5** consecutive complete valid batches; legitimate `NO_TRADE` or `RESEARCH_PAPER_CANDIDATE` after complete marks; `ABSTAIN` / missing evidence is failure
- Digests hash **actual file content** (attestation, inputs, shortlist, config) plus clean SHA
- The marker `.txt` records `pipeline_ok`, `completed_contracts`, `abstention_class`, `decision_kind`, `session_date`, `expiry`, frame/decision digests, `sustained_valid_batches`, and `risk_exercised`; parsing and readiness refuse GO if any is missing, if the artifact is from another market session, or if scope/expiry differ
- Success report written only on success; failures write `.failed.json` and remove success artifacts
- Measured compute/score/wall latency recorded in `.full.json`, plus sustained p50/p95/p99/max wall latency, sample size, backlog, and abstention/decision/reason-category counts (no raw market values)

### Same-session warmup window

The preflight samples only through the thread-safe source path and reports a warmup state (`COLD`, `INGESTING`, `CONTEXT_PARTIAL`, `READY`, `SESSION_INSUFFICIENT`) with the actual underlying M1 count against 256 and the contiguous per-contract option M1 points against 32. It waits until `READY` or the authorization's `expires_utc`; it never forces GO and never fills context from a prior session.

- 256 same-session M1 underlying bars counted from the 09:30 ET open means `READY` is **not possible before about 13:46 ET** on that day. Option points accrue only from the live ingest itself, so `READY` also requires at least 32 contiguous minutes of ingest per frozen contract: the earliest time is the later of 13:46 ET and ingest start + 32 minutes.
- If the remaining regular session cannot reach these counts, the preflight stops with `SESSION_INSUFFICIENT` NO-GO and reports the actual counts.
- The current scope expires **2026-12-18** (regular close 16:00 ET). The next attempt must be planned for that day, with an authorization window that starts ingest by about 13:14 ET (32 minutes before 13:46 ET) and expires before regular close, otherwise the dated scope ends and a **G5 review of the next monthly** is required. The scope is never rolled silently.

## Step 2 — First paper session (only if readiness is GO)

Separate `mode: paper_session` authorization. Readiness re-compares current digests, clean tree, attestation, and preflight flags before GO.

## Explicitly out of scope

- live or broker order submission
- G1 real market-data persistence unlock
- automatic dated-scope roll past 2026-12-18
- licensing-document requests or entitlement probes as rights proof
- treating discovery or failed preflight as GO
- merge of PR #23 or PR #24 without separate owner authorization
