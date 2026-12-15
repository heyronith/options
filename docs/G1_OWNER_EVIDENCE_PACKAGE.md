# G1 — Owner evidence package (permissions gate)

**Status:** prepared for owner action — **not satisfied**.  
**Marker string `G1_RIGHTS_EVIDENCE_RECORDED` must not appear in this file.**  
**Do not enable real market-data persistence until evidence is recorded, independently reviewed, and owner-accepted.**

Companion investigation: [G1_RIGHTS_INVESTIGATION.md](G1_RIGHTS_INVESTIGATION.md).

---

## Purpose

Define the minimum written evidence required to unlock **scoped** real observation persistence (local and/or R2) under the rights fence. A marker string alone is never sufficient. Evidence must be **scope-specific**, **verifiable**, and the fence must **fail closed** when evidence is missing, expired, or revoked.

---

## Required owner actions (checklist)

1. Locate account/entitlement paperwork for Webull OpenAPI **non-display** market data covering the instruments you intend to collect (US equities / OPRA options as applicable).
2. Extract (redact account IDs / personal data) the clauses that affirmatively authorize:
   - Client-side **retention** of quotes/bars for private research
   - Optional **private cloud object storage** (R2) if cloud persistence is desired
   - Any **derived use** limits (features/models) relevant to this project
3. Record **scope** explicitly: products, venues, symbols/classes, retention duration, redistribution prohibition, geography.
4. Record **effective / expiration / revocation** dates or “until revoked” with review cadence.
5. Place redacted evidence outside git (or in an owner-only path), then create a tracked evidence stub only after independent review of the redacted set.
6. Do **not** contact Webull support unless you explicitly authorize that outreach in a separate message.

---

## Evidence file contract (when authorized)

Future evidence file (path configured via `rights_evidence_path`) must contain **all** of:

| Field | Requirement |
|---|---|
| `G1_RIGHTS_EVIDENCE_RECORDED` | Exact marker on its own line |
| `scope:` | Machine-readable scope id (e.g. `local_research_opra_nondisplay_no_redistrib`) |
| `products:` | Entitled products (e.g. OPRA Real-Time Non-Display, Nasdaq Basic, …) |
| `retention:` | What may be retained (quotes / bars / both) and max retention window |
| `sinks:` | Allowed sinks (`local_parquet`, `r2`, …) — omit sinks that are not authorized |
| `effective_utc:` | ISO-8601 start |
| `expires_utc:` | ISO-8601 end **or** `until_revoked` plus `review_by_utc:` |
| `source_docs:` | Redacted document titles/dates (no secrets) |
| `fail_closed:` | Must state that missing/expired/revoked evidence denies real persistence |

**Fence behavior (implementation target in 3E):**

- Missing path / missing marker / unknown scope → deny real provenance (current default).
- `expires_utc` in the past → deny.
- Scope that does not include the requested sink or product → deny.
- Synthetic trusted paths remain independent of G1.

---

## Independent of G2

- **G2-only synthetic R2** (synthetic objects in Cloudflare) may be owner-authorized without G1.
- **Real** collection into local or R2 storage still requires **G1 + per-session owner authorization**.

---

## Stop condition

Stop here until the owner supplies redacted agreement excerpts and authorizes creating the evidence file. Do not invent permissions, BBO, or as-of stamps.
