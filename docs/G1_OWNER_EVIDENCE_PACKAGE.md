# G1 — Owner evidence package (permissions gate)

**Status:** **not satisfied**. Owner confirmation on 2026-12-16 reopened 3E planning. Independent Workstream A plan ACCEPT treats missing G1 fields as an activation blocker, not an engineering blocker. The evidence file remains unrecorded. Public FAQ/ToS remain insufficient. December 17, 2026 inspection found no owner-supplied G1 file in the repository, `.local/`, or `data/`. Missing fields are listed in `PROGRESS.md`; they were not invented.
**Marker string `G1_RIGHTS_EVIDENCE_RECORDED` must not appear in this file.**  
**Do not enable real market-data persistence until evidence is recorded, independently reviewed, and owner-accepted.**
See [OWNER_AUTHORIZATION_2026-12-16.md](OWNER_AUTHORIZATION_2026-12-16.md).

Companion investigation: [G1_RIGHTS_INVESTIGATION.md](G1_RIGHTS_INVESTIGATION.md).

---

## Purpose

Define the minimum written evidence required to unlock **scoped** real observation persistence (local and/or R2) under the rights fence. A marker string alone is never sufficient. Evidence must be **scope-specific**, **verifiable**, and the fence must **fail closed** when evidence is missing, expired, or revoked.

---

## Required owner actions (checklist)

Do these **in order**. Nothing below invents permissions; public FAQ alone does **not** satisfy G1.

1. **Locate** account/entitlement paperwork for Webull OpenAPI **non-display** market data covering the instruments you intend to collect (US equities / OPRA options as applicable). Prefer OPRA Real-Time Non-Display / Nasdaq Basic exhibits over app-quote ToS alone.
2. **Extract** (redact account IDs / personal data) the clauses that affirmatively authorize:
   - Client-side **retention** of quotes/bars for private research
   - Optional **private cloud object storage** (R2) if cloud persistence is desired
   - **Derived use** (features, models, offline research artifacts) within the stated research scope
3. **Record** approved **product / feed / source** explicitly (not “market data” generically).
4. **Record scope**: products, venues, symbols/classes, retention duration, redistribution prohibition, geography.
5. **Record** **effective / expiration / revocation** dates or `until_revoked` with a **review_by_utc** cadence.
6. **Store** redacted evidence **outside git** (or owner-only path). Do **not** commit raw agreements.
7. **Reply in-thread** with authorization text exactly in this form (fill brackets):

   > G1 evidence authorized for review. Scope id: `[scope_id]`. Sinks: `[local_parquet|r2|…]`. Retention: `[…]`. Derived use: `[yes/no + bounds]`. Expires: `[ISO-8601|until_revoked]`. Review by: `[ISO-8601]`. Redacted source docs: `[titles/dates]`. Proceed with 3E evidence stub + independent review only — no real collection yet.

8. Do **not** contact Webull support unless you explicitly authorize that outreach in a separate message.
9. Do **not** set `allow_real_market_persistence: true` yourself; that unlock is a post-review 3E code change.

---

## Evidence file contract (when authorized)

Future evidence file (path configured via `rights_evidence_path`) must contain **all** of:

| Field | Requirement |
|---|---|
| `G1_RIGHTS_EVIDENCE_RECORDED` | Exact marker on its own line (**necessary, not sufficient**) |
| `scope:` | Machine-readable scope id (e.g. `local_research_opra_nondisplay_no_redistrib`) |
| `products:` | Entitled products (e.g. OPRA Real-Time Non-Display, Nasdaq Basic, …) |
| `feeds:` | Approved feeds/sources (OpenAPI REST / stream / historical bars as authorized) |
| `source:` | Provider source identity (Webull OpenAPI non-display) |
| `retention:` | What may be retained (quotes / bars / both) and max retention window |
| `derived_use:` | Explicit yes/no + bounds for features/models/offline research derivation |
| `sinks:` | Allowed sinks (`local_parquet`, `r2`, …) — omit sinks that are not authorized |
| `effective_utc:` | ISO-8601 start |
| `expires_utc:` | ISO-8601 end **or** `until_revoked` |
| `review_by_utc:` | Next mandatory review date (required when `until_revoked`) |
| `revocation:` | How revocation is detected/applied; fence must fail closed on revoke |
| `source_docs:` | Redacted document titles/dates (no secrets) |
| `fail_closed:` | Must state that missing/expired/revoked/mismatched-scope evidence denies real persistence |

**Fence behavior (implementation target in 3E):**

- Missing path / missing marker / unknown scope / unknown product-feed-source → deny real provenance (current default).
- `expires_utc` in the past or `review_by_utc` overdue → deny.
- Scope that does not include the requested sink, product, feed, or derived-use → deny.
- Synthetic trusted paths remain independent of G1.

---

## Independent of G2

- **G2-only synthetic R2** (synthetic objects in Cloudflare) may be owner-authorized without G1 after package review.
- **Real** collection into local or R2 storage still requires **G1 + per-session owner authorization**.

---

## Stop condition

Stop here until the owner supplies redacted agreement excerpts and authorizes creating the evidence file. Do not invent permissions, BBO, or as-of stamps. This package is a checklist — not evidence.
