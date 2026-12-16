# G2 — Step-by-step Cloudflare R2 configuration (owner)

**Audience:** owner with an existing Cloudflare account.  
**Goal:** create one **private** Standard R2 bucket and a **least-privilege** S3 API token for **synthetic-only** Phase 3F.  
**Do not** paste secret values into git, chat, CI, or screenshots.  
**G1 stays pending** — this path is synthetic objects only. No real market data. No Phase 4.

Official docs: [R2 get started](https://developers.cloudflare.com/r2/get-started/) · [R2 API tokens](https://developers.cloudflare.com/r2/api/tokens/) · [Pricing](https://developers.cloudflare.com/r2/pricing/) (rechecked **2026-12-15**).

---

## Before you click anything

1. Confirm you are signed into the correct Cloudflare account (the one already registered for this project).
2. Prefer **Standard** storage (free tier applies only to Standard — not Infrequent Access).
3. Planned bucket name (change only if you prefer another unique name): `optionsbeta-synth-dev`.
4. After setup, reply in-thread with the **G2 authorization template** in [G2_R2_SETUP_PACKAGE.md](G2_R2_SETUP_PACKAGE.md) and confirm locally that `R2_*` env vars are set (**names only** in chat: present/absent).

---

## Step 1 — Open R2

1. Go to [https://dash.cloudflare.com/](https://dash.cloudflare.com/).
2. Select your account.
3. In the left sidebar, open **R2 Object Storage** (sometimes labeled **R2**).
4. If prompted to enable R2 for the account, accept. This does **not** by itself create a bucket or API token.

---

## Step 2 — Create one private bucket

1. Click **Create bucket**.
2. **Bucket name:** `optionsbeta-synth-dev` (or your chosen unique name — lowercase, DNS-safe).
3. **Location:** leave default / automatic unless you have a hard region preference (document any override in your G2 reply).
4. **Storage class:** **Standard** (required for free-tier eligibility).
5. Create the bucket.
6. Open the new bucket → **Settings**.
7. Confirm there is **no public access** / public bucket URL enabled. This project requires a **private** bucket only.
8. Note the bucket name exactly (case-sensitive for env `R2_BUCKET`).

---

## Step 3 — Copy Account ID

1. Still under **R2**, open **Overview** (account-level R2 home, not inside a single object).
2. Copy **Account ID** (hex string shown on the R2 overview).
3. You will set local env `R2_ACCOUNT_ID=<that value>` later — do not paste it into git or PR comments if you treat it as sensitive; Account ID is often considered non-secret but prefer not to publish it.

---

## Step 4 — Create an S3-compatible API token (least privilege)

1. On the R2 overview, open **Manage R2 API Tokens** (or **API** → R2 token management from the R2 UI).
2. Click **Create API token**.
3. **Token name:** `optionsbeta-synth-dev-rw` (or similar).
4. **Permissions:**
   - Allow **Object Read & Write** on **only** the bucket `optionsbeta-synth-dev`.
   - Do **not** grant Admin Read & Write account-wide.
   - Do **not** grant permission to all buckets.
5. **TTL / expiration (recommended):** set an expiration you will renew consciously (e.g. 90 days), or document “no expiry” and a review date in your G2 reply.
6. Create the token.
7. **Immediately** copy the **R2 S3 API** pair (not a general Cloudflare API token):
   - **Access Key ID** (exactly **32** characters) → `R2_ACCESS_KEY_ID`
   - **Secret Access Key** (longer) → `R2_SECRET_ACCESS_KEY`  
   Do **not** put the Secret into `R2_ACCESS_KEY_ID` (a common mistake; R2 rejects Access Key ID length ≠ 32).  
   The secret is shown **once**. Store it only in a local untracked `.env`.

---

## Step 5 — Endpoint URL

Construct the S3 API endpoint (no trailing slash):

```text
https://<ACCOUNT_ID>.r2.cloudflarestorage.com
```

Set local env:

```text
R2_ENDPOINT=https://<ACCOUNT_ID>.r2.cloudflarestorage.com
```

Jurisdictional / custom domains are **out of scope** for G2-synth.

---

## Step 6 — Local `.env` only (never commit)

In the project root `.env` (gitignored), set **names from** `.env.example`:

```text
R2_ACCOUNT_ID=...
R2_ACCESS_KEY_ID=...
R2_SECRET_ACCESS_KEY=...
R2_BUCKET=optionsbeta-synth-dev
R2_ENDPOINT=https://<ACCOUNT_ID>.r2.cloudflarestorage.com
```

Checks:

- `.env` is ignored by git (`git check-ignore -v .env` should say ignored).
- `git status` does **not** list `.env`.
- Never put real values into `config/system.yaml` (R2 stays `enabled: false` until a reviewed unlock PR).

---

## Step 7 — Reply to authorize implementation (required)

Reply in the project chat/PR with this template filled in:

> G2 synthetic R2 authorized. Bucket name: `[optionsbeta-synth-dev]`. Cost ceilings accepted: storage ≤`[2]` GB, Class A ≤`[50k]`/mo, Class B ≤`[500k]`/mo, soft alert `$[2]`/mo, hard review `$[5]`/mo. Local `R2_*` env vars: present. Proceed with least-privilege **synthetic-only** client implementation. No real market data. No Phase 4. G1 remains pending.

Until that reply exists, code keeps R2 disabled and the live client factory refuses to construct.

---

## Step 8 — What you should **not** do

- Do not enable public access or custom domains for this bucket.
- Do not create Infrequent Access buckets for this project’s free-tier path.
- Do not upload Webull/real market data.
- Do not put credentials in GitHub Actions secrets unless separately authorized.
- Do not enable `storage.r2.enabled` or `allow_synthetic_connectivity_test` in committed YAML until a reviewed unlock PR after your G2 reply.
- Do not start Phase 4 or live trading.

---

## Pricing snapshot (official page, 2026-12-15)

| Item | Standard |
|---|---|
| Free tier | 10 GB-month · 1M Class A · 10M Class B / month |
| Storage | **$0.0185 / GB-month** (new PAYG on/after 2027-01-01; existing PAYG before that date keeps **$0.015** until **2027-03-15**, then $0.0185) |
| Class A | $4.50 / million |
| Class B | $0.36 / million |
| Egress | Free (confirm current policy on the pricing page) |

Project synthetic envelope (≤2 GB, ≤50k A, ≤500k B) fits free tier if this is the only R2 usage. Soft alert **$2/mo** / hard review **$5/mo** are **owner planning ceilings**, not Cloudflare hard caps.
