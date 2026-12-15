# G2 — Cloudflare R2 setup package (synthetic-first)

**Status:** prepared for owner cost review — **not authorized**.  
**Do not create buckets, API tokens, or commit credentials.**  
**G2-synth may be authorized independently of G1; real data in R2 still requires G1 + session auth.**

---

## Cost estimate (planning only)

Sources: [Cloudflare R2 pricing](https://developers.cloudflare.com/r2/pricing/) — confirm on official page before any signup.

| Item | Planning figure |
|---|---|
| Storage (Standard) | Free tier historically **10 GB-month**; paid ~**$0.015/GB-month** (path to ~**$0.0185** for new subscriptions after 2027-01-01 — verify) |
| Class A ops | ~**$4.50 / million** |
| Class B ops | ~**$0.36 / million** |
| Egress | Free on R2 (confirm current policy) |
| Small research corpus target | Fit free tier when possible; ~**$2/month** upper planning envelope for light batched use — **not a guarantee** |

Assumptions for this project’s synthetic Phase 3 cloud path:

- Batched Parquet parts + small manifests (not per-quote puts)
- DuckDB cloud reads are Class B-heavy; prefer local verified paths in CI
- No public buckets; no CDN redistribution

---

## Owner setup steps (after explicit G2 authorization)

1. Create a Cloudflare account (if none) — owner action only.
2. Enable R2; create **one private bucket** dedicated to this project (name example: `optionsbeta-synth-dev`).
3. Create an API token with **least privilege**: object read/write on that bucket only; no account-wide admin.
4. Store credentials in a local untracked `.env` (names only in `.env.example`):
   - `R2_ACCOUNT_ID`
   - `R2_ACCESS_KEY_ID`
   - `R2_SECRET_ACCESS_KEY`
   - `R2_BUCKET`
   - `R2_ENDPOINT` (S3-compatible endpoint)
5. Confirm bucket is **non-public** and default encryption acceptable.
6. Reply in-thread with authorization text such as: “G2 synthetic R2 authorized for bucket \<name\>; proceed with synthetic client only.”

---

## Implementation scope after authorization (code, still no real data)

- S3-compatible client behind a narrow interface (`put_part`, `get_part`, `list_manifest`)
- Manifest keys mirror local layout: `datasets/<dataset>/session_date=…/run=…/batch-*.parquet`
- Rights fence: trusted_synthetic seals required; real provenance still denied without G1
- DuckDB: optional `read_parquet` over https/presigned — fail closed on checksum/manifest mismatch
- Tests: moto/localstack **or** recorded synthetic fixtures; never require live Cloudflare in default CI

---

## Explicit non-goals until further authorization

- No real Webull market-data upload
- No public ACL / sharing
- No production cost commitment beyond owner-approved free-tier/light use
- No Phase 4 / orders

---

## Stop condition

Stop before any Cloudflare provisioning or credential creation until the owner explicitly authorizes G2 after reviewing this cost package.
