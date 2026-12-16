# G2 — Cloudflare R2 setup package (synthetic-first)

**Status:** prep ready — **owner Cloudflare configuration + authorization reply still required**.  
**G1 remains pending** (independent of this package).  
**Do not commit credentials. Live R2 client stays locked until your G2 reply and a reviewed unlock PR.**  
**G2-synth may be authorized independently of G1; real data in R2 still requires G1 + session auth.**

**Click-by-click setup:** [G2_CLOUDFLARE_SETUP_STEPS.md](G2_CLOUDFLARE_SETUP_STEPS.md)

Official pricing: https://developers.cloudflare.com/r2/pricing/  
Page last rechecked: **2026-12-15**.

---

## Official Standard pricing (planning — not a guarantee)

| Item | Official figure (Standard) |
|---|---|
| Free tier | **10 GB-month** storage, **1M Class A / month**, **10M Class B / month** |
| Storage | Displayed Standard rate **$0.0185/GB-month**; existing PAYG started **before 2027-01-01** keep **$0.015/GB-month** until **2027-03-15**, then $0.0185; new/re-subscribe on/after **2027-01-01** pay $0.0185 from the start |
| Class A | **$4.50 / million** |
| Class B | **$0.36 / million** |
| Direct egress | Free (confirm current policy) |

---

## Projected research corpus (synthetic planning envelope)

Assumptions for this project’s **synthetic** Phase 3 cloud path (batched Parquet + manifests; not per-quote puts):

| Metric | Planning projection |
|---|---|
| Stored corpus | **≤ 2 GB** active synthetic research set (frames + quotes + candles + manifests) |
| Monthly Class A | **≤ 50k** (batch puts + manifest updates) |
| Monthly Class B | **≤ 500k** (DuckDB / verification reads) |
| Frame/candle overhead | Decision frames and candle revisions add roughly **5–15%** object count vs quote-only batches in local synthetic runs (measure on authorized synthetic upload; do not invent production volumes) |
| Monthly cost ceiling (alert) | Stay inside free tier when possible; soft alert at **$2/month**; hard stop review at **$5/month** — **planning ceilings, not guarantees** |

Cost formula (paid Standard, illustrative):  
`storage_gb * rate + (class_a_millions * 4.50) + (class_b_millions * 0.36)`.

---

## Required owner actions (before any provisioning)

1. **Re-confirm** current official Standard pricing at https://developers.cloudflare.com/r2/pricing/ (figures below were checked against the Dec 8, 2026 page note; they can change).
2. **Accept** the planning envelope (≤2 GB, ≤50k Class A / month, ≤500k Class B / month; soft alert $2/month; hard review $5/month) **or** state different ceilings in your authorization reply.
3. **Reply in-thread first** with authorization text exactly in this form (fill brackets) — **before** creating a bucket or token:

   > G2 synthetic R2 authorized. Bucket name: `[optionsbeta-synth-dev]`. Cost ceilings accepted: storage ≤`[2]` GB, Class A ≤`[50k]`/mo, Class B ≤`[500k]`/mo, soft alert `$[2]`/mo, hard review `$[5]`/mo. Proceed with least-privilege credentials and **synthetic-only** client implementation. No real market data. No Phase 4.

4. Only after that reply (and confirmation to proceed with provisioning):
   1. Create/use Cloudflare account — owner action only.
   2. Enable R2; create **one private bucket** with the authorized name.
   3. Create an API token with **least privilege**: object read/write on that bucket only; no account-wide admin.
   4. Store credentials in a local untracked `.env` (names only in `.env.example`):
      - `R2_ACCOUNT_ID`
      - `R2_ACCESS_KEY_ID`
      - `R2_SECRET_ACCESS_KEY`
      - `R2_BUCKET`
      - `R2_ENDPOINT` (S3-compatible endpoint)
   5. Confirm bucket is **non-public** and default encryption acceptable.
5. **Never** paste secret values into git, chat, or CI. Confirm in-thread only that env vars are set locally (`R2_*` present / absent).

---

## Implementation scope after authorization (code, still no real data)

- S3-compatible client behind a narrow interface (`put_part`, `get_part`, `list_manifest`)
- Manifest keys mirror local layout: `datasets/<dataset>/session_date=…/run=…/batch-*.parquet`
- Rights fence: trusted_synthetic seals required; real provenance still denied without G1
- DuckDB: optional cloud read — fail closed on checksum/manifest mismatch
- Tests: recorded synthetic fixtures; never require live Cloudflare in default CI
- Emit measured GB and Class A/B counts after first authorized synthetic upload for ceiling checks

---

## Explicit non-goals until further authorization

- No real Webull market-data upload
- No public ACL / sharing
- No production cost commitment beyond owner-approved free-tier/light use
- No Phase 4 / orders
- No provisioning in this PR

---

## Stop condition

Stop before any Cloudflare provisioning or credential creation until the owner explicitly authorizes G2 after reviewing this cost package. G2 synthetic approval may proceed independently of G1.
