# Project progress

Status: Phase 0 audit complete; Phase 1 scaffold complete. No brokerage account access, credentials, real market data, model benchmark, historical performance evaluation, order submission, or live trading has occurred.

## Phase 0 audit

The compatibility/API audit and sources are recorded in [PHASE0_AUDIT.md](PHASE0_AUDIT.md). Critical architectural findings:

- The reviewed Webull public market stream lists stocks, ETFs, futures, crypto and event contracts, but not options. Option snapshots are documented as HTTP requests with a 20-symbol cap; history provides trades and OHLCV, not historical bid/ask quotes and displayed sizes. This does not support the proposed streamed option quote hot path or realistic quote-based historical fill validation.
- Webull OpenAPI option data requires an approved/funded account and a separate OPRA real-time non-display entitlement. The user's entitlement, cost, permissions, and data-use rights are unverified.
- The public option contract listing schema did not expose enough reviewed detail to validate adjusted deliverables, multiplier, exercise and settlement fields. Contract ingestion must fail closed until this is verified.
- The option snapshot response schema and field names are now confirmed from Webull's published page, but `instrument_id` is optional in its schema; the internal normalizer deliberately rejects records without it to preserve stable contract identity.
- A $100 starting value with a fixed 5% full-premium risk cap means the eligible standard option universe may often be empty. Keep the limit unchanged.
- Local PyTorch/MPS or forecasting-model performance, predictive edge, complete end-to-end latency and trade feasibility are unknown. No performance figures are claimed.

## Phase 1 implementation

- Added a Python 3.12.13 `uv` environment, exact direct pins and hash-locked `uv.lock`. Hatchling is pinned in both the build declaration and development extra so its build dependencies are in the lock.
- Added strict YAML config validation, immutable typed schemas using exact `Decimal` values and UTC nanosecond fields, explicit feature missingness, and conservative partial-data defaults.
- Added an injected system/replay clock, deterministic ordered replay, bounded asynchronous event fan-out, duplicate suppression, explicit backpressure, closed-bus and no-subscriber errors.
- Added a mock broker that accepts only explicitly marked synthetic fixtures, plus a read-only Webull option snapshot normalizer over an injected GET-only protocol. This adapter is tested with a fake transport; no Webull client, credentials or network endpoint were called.
- Added `.env.example` with names only and `.gitignore` rules for secrets, generated environments, data, models and logs. No order submission interface exists; config rejects live mode and any enabled order submission.
- Added README setup/run instructions. When the Phase 1 scaffold was first completed, the local workspace had no `.git` metadata; the GitHub bootstrap for this review is recorded below.

## Validation and environment

- Local runtime observed: macOS 26.5.2 ARM64, CPython 3.12.13; system `python3` still resolves to 3.9.6. The user's M4/24 GB machine specification is treated as supplied context; model/thermal benchmarks were not run.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv sync --extra dev --locked --python 3.12.13` — passed; project built and exact locked dependencies installed.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13` — passed; 17 packages resolved consistently.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked pytest -q` — passed, 28 tests in 0.10s. Intermediate validation caught a stale enum default and a stale midpoint docstring assertion; both were corrected before the passing run.
- Config smoke check — passed, output `offline_replay mock False False` (mode, broker, order submission, live trading). Read-only surface scan found no POST or order submission methods. `.env` is ignored while `.env.example` remains included.

## GitHub workflow bootstrap and security audit

- Initial state: the local workspace had no `.git` directory or history. The designated GitHub repository was empty, public, defaulted to `main`, and had no branches. A minimal README root commit (`2aaca2a1e417a9af670bfa981b433031d58a6a89`) and a separate read-only CI bootstrap commit (`f707e69b3c5e8331c4d0341513d4d057ce020e9f`) were created on `main` so pull-request validation exists on the default branch.
- Security audit before publishing: inspected the complete project file inventory and searched for private-key blocks, common AWS/GitHub/OpenAI token forms, secret/access-token/account-number assignments and credential-bearing filenames. No credential-pattern matches or private identity files were found. There was no prior local Git history and the GitHub history initially had no commits. The only option-quote fixture is explicitly synthetic; there are no CSV, Parquet, database or external market-data files in the source tree.
- Expanded `.gitignore` for environment files, credential/key material, data/dataset/market-data directories, common market-data formats, databases, models, logs and local build/test artifacts. The `.env.example` names are the only allowed environment-file exception.
- Updated this `AGENTS.md` with the GitHub single-source-of-truth protocol, per-phase branches and pull requests, mandatory independent review, explicit merge/live-trading authorization, security scans, progress records and architecture-approval rules. Added a pull-request template for acceptance, validation, safety, blockers and review.
- Added a minimal-permission GitHub Actions workflow, pinned to immutable action commit SHAs. It runs on `phase-*` branch pushes and pull requests to `main`; it installs the locked environment, checks the lock, asserts offline/risk safety, then runs tests. The first remote push run for implementation commit `9aeb05f2518f328f9e7a4086178286cd7f59742d` completed successfully (run `49352570558`). The later push and pull-request runs also passed; see the review checkpoint below.
- Local `gh auth status` reports the saved CLI token is invalid. GitHub writes were performed through the connected GitHub integration, which confirmed repository push/admin permission; the local `origin` uses the credential-free public HTTPS URL. No GitHub or brokerage token values were read or printed.
- Additional local checks after the workflow changes: 28 tests passed; lock check passed; offline safety assertion passed; Actions YAML parsed successfully with read-only workflow permissions; secret-pattern and data-artifact scans returned no hits.
- Review checkpoint: [PR #1](https://github.com/heyronith/options/pull/1) targets `main` and remains open/unmerged. No independent review has been submitted yet. Do not merge or begin Phase 2 until independent technical review is complete and the user explicitly authorizes the next action. Push and PR Actions runs 3 and 4 passed for the initial implementation head; this progress-only update will trigger a new push check on its resulting commit.

## Remaining blockers and next steps

Do not begin a live or paper execution loop until Phase 2 verifies data interfaces and the missing option stream/quote history blocker is resolved or scope is explicitly redesigned. Next gated work is Phase 2 market-data ingestion, buffers, chain discovery, rate limiting and stale-data handling, using only verified read-only interfaces and clearly labeled fixtures. Later phases remain unstarted.

Before collecting or evaluating real options data, verify account eligibility, OPRA non-display permissions, price, retention/data-use rights and historical quote/chain coverage. Verify complete contract metadata and SDK behavior without introducing secrets. Without historical quotes, do not claim executable fills, edge, or strategy performance from option bars or trade prints.

No live activation is enabled or authorized. No live orders, real account access, invented fills, or fabricated market observations have been used.
