# Project progress

## Phase 2 start — 2026-12-14

- Independent review accepted Phase 0/1 at `da63945a0239be8f689dd4a3b47b7696230928af`. The owner authorized merge; PR #1 merged as `40d63488f51a348510e690c3e4f77c3a331459c9`. Phase 2 branch: `phase-02-market-data`.
- Owner approved Webull exclusively: equity MQTT and prioritized option HTTP snapshots, no alternative providers or new paid subscriptions. No permission was given to access credentials or send authenticated requests.
- Current official [streaming guide](https://developer.webull.com/apis/docs/market-data-api/data-streaming-api/) lists equities but not options. The [SDK guide](https://developer.webull.com/apis/docs/market-data-api/getting-started/) documents `DataStreamingClient`, callbacks, `subscribe` and `connect_and_loop_forever`. The [FAQ](https://developer.webull.com/apis/docs/market-data-api/faq/) says reconnect requires resubscription and missed messages are not replayed. Option [snapshot documentation](https://developer.webull.com/apis/docs/reference/option-snapshot/) defines `quote_time` as the bid/ask update time, distinct from response latency, and limits batches to 20 symbols. [Permissions](https://developer.webull.com/apis/docs/market-data-api/overview/) list OpenAPI equity and OPRA non-display permissions; the owner reports existing access, but exact entitlements, rights and retention remain unverified.
- Phase 2 implementation, SDK compatibility, authenticated connectivity, historical coverage and latency measurements are not complete. No real data, credentials or orders were accessed. Resume by verifying exact SDK methods and response schemas and implementing the approved components with deterministic fixtures; do not claim completion before acceptance tests and independent review.

### Offline primitives checkpoint

- Added a single-owner monotonic rolling-window rate limiter with configurable headroom and a conservative full-window startup delay; a bounded priority scheduler; and bounded quote/candle storage with duplicate, conflict, out-of-order and future detection plus freshness/skew checks. These are independent primitives, not a connected ingestion pipeline. Scheduler fairness, network failure orchestration, multi-endpoint centralized budgets, gap lifecycle and metadata validation remain to be implemented.
- Webull's [published stream definition](https://developer.webull.com/apis/docs/market-data-api/data-streaming-api/) describes `Basic.timestamp` as a string without specifying its unit; the currently rendered [contract-list reference](https://developer.webull.com/apis/docs/reference/option-contract-list/) omits request and response fields. Do not infer either format. SDK source confirms `DataStreamingClient.subscribe(symbols, category, sub_types, depth=None, overnight_required=None)`, but pinned SDK installation/import and callback payload compatibility are unverified. No authenticated requests were made. Obtain authoritative schema/SDK evidence before wiring normalization or chain discovery.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv sync --extra dev --locked` and `uv run --locked pytest -q`: 51 passed. An initial sandboxed rebuild failed due to DNS access; rerunning the locked sync with approved network access succeeded. No real connectivity, performance, data rights or retention validation performed. Draft PR #2 remains incomplete and must not be merged.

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
- Review checkpoint: [PR #1](https://github.com/heyronith/options/pull/1) targets `main` and remains open/unmerged. The changes-required review comment is recorded at [issue comment 7711087305](https://github.com/heyronith/options/pull/1#issuecomment-7711087305); GitHub did not record it as a formal review because it came from the linked PR owner account. Corrections are being pushed for re-review. Do not merge or begin Phase 2 until independent technical review is complete and the user explicitly authorizes the next action.

## Review correction set — 2026-12-14

The review corrections remain on `phase-01-foundation`; no risk constraint or live-trading setting changed.

- **P1 — subscription cancellation:** replaced the two-child-task race in `Subscription.get()` with a single availability event and queue check. Cancellation before `get()` returns leaves the item queued; after return, the caller owns it. Close wakes waiters and queued events still drain. Added cancellation-before-publish, publish/cancel race, waiting-close, and replay-ack receipt tests.
- **P1 — replay clock as-of consistency:** replay now publishes one event and waits for every subscribed handler to acknowledge processing before advancing `ReplayClock`. A replay-session lock serializes producers sharing a clock. Tests use delayed handlers and two subscribers to prove both observe each event's own timestamp and test concurrent producers sharing the clock, with no `sleep(0)` scheduling assumption.
- **P1 — event schema contracts:** immutable event-type/payload and event-type/version registries currently support only version 1. Construction rejects mismatches/unknown versions; serialization revalidates the contract and payload mapping, including objects created through `model_construct()`. New versions require an explicit migration/compatibility change and test. Added mismatch, unsupported-version, serialization-invalid, and round-trip regression tests.
- **P2 — replay backpressure/failure behavior:** replay's acknowledgement barrier bounds in-flight events, so replay longer than queue capacity works with active consumers and a stalled consumer intentionally pauses the clock. Backpressure/no-subscriber failures occur before enqueue; the clock remains at the attempted event time and the same event can be retried after recovery. A subscriber closing after enqueue fails that event; it cannot be retried on the same bus. Added long-replay, genuinely stalled-consumer, pre-enqueue backpressure/retry, and post-enqueue subscriber-close tests.
- **P2 — Webull snapshot coverage and identity:** empty/partial provider batches for non-empty requests now raise `IncompleteSnapshotBatchError` with requested symbols, missing symbols, and the valid returned quotes. The adapter never caches quotes, so it cannot carry forward a missing quote or refresh its age. Duplicate instrument IDs, symbol-to-ID changes, ID-to-symbol changes, and fractional millisecond timestamps fail closed. Identity is committed only after a complete batch. Added empty/partial-after-complete, identity, duplicate-ID, and fractional timestamp regressions.
- **P2 — configuration normalization/uniqueness:** ticker names are uppercased before uniqueness checks; a `SafeLoader` subclass rejects duplicate YAML mapping keys at every level; configured forecast horizons must be multiples of the candle interval. Added negative tests for `SPY`/`spy`, duplicate YAML keys, and misaligned horizons.
- **Architecture gate retained:** the published Webull stream still does not document option events; option snapshots are rate-limited HTTP calls (300 requests/minute production, 30/minute sandbox; 20 symbols/request). Before Phase 2, obtain owner approval for either a bounded snapshot-polling research scope or an alternative entitled feed, with freshness, coverage, priority, retry and rate-limit budgets. Historical bid/ask coverage and data rights remain unverified; no quote-history-based fill validation or trading edge is claimed.
- **Validation on the corrected tree:** `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv sync --extra dev --locked` — passed; `uv lock --check --python 3.12.13` — passed; offline/mock/risk safety assertions — passed; `uv run --locked pytest -q` — **45 passed**. No dependency versions or lock entries changed.
- Await independent re-review on the pushed correction commit. Keep PR #1 open, do not merge and do not start Phase 2.

## Independent re-review corrections

- Producer cancellation and subscriber failure now invalidate the replay bus and clock; recovery requires a fresh bus and clock from a reconciled checkpoint. Ordinary publishing cannot bypass a pending replay barrier, and session failure is independent of dedupe eviction. Pre-enqueue backpressure remains retryable.
- Removed the duplicate test definition. Added bounded cancellation and subscriber-failure regressions, including a dedupe capacity of one and attempted ordinary publishing. Full locked suite: 47 passed. Lock validation and offline safety checks passed.
- Phase 3 must add a canonical event-type/version dispatcher for mixed-event deserialization before storage integration. Re-review remains pending; no merge or Phase 2 work is authorized.

## Remaining blockers and next steps

Do not begin a live or paper execution loop until Phase 2 verifies data interfaces and the missing option stream/quote history blocker is resolved or scope is explicitly redesigned. Next gated work is Phase 2 market-data ingestion, buffers, chain discovery, rate limiting and stale-data handling, using only verified read-only interfaces and clearly labeled fixtures. Later phases remain unstarted.

Before collecting or evaluating real options data, verify account eligibility, OPRA non-display permissions, price, retention/data-use rights and historical quote/chain coverage. Verify complete contract metadata and SDK behavior without introducing secrets. Without historical quotes, do not claim executable fills, edge, or strategy performance from option bars or trade prints.

No live activation is enabled or authorized. No live orders, real account access, invented fills, or fabricated market observations have been used.
