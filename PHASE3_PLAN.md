# Phase 3 plan — hybrid storage, replay, and cumulative integration

**Status:** amended plan — awaiting independent re-review of [comment 7744351599](https://github.com/heyronith/options/pull/3#issuecomment-7744351599). **No implementation in this PR.**  
**Base:** merged `main` after Phase 2 scoped completion (`3bcb4b3` / PR #2).  
**Owner architecture (approved for planning):** Cloudflare R2 (compressed historical Parquet) · DuckDB cloud queries · minimal local SQLite · complete isolation of storage from the real-time trading pipeline · ~$2/month initial cloud budget estimate (not a cost guarantee).

**Owner priorities for this phase:** (1) minimal local storage, (2) reliable historical replay, (3) efficient cloud storage, (4) complete isolation of storage operations from the real-time trading pipeline.

**Cloudflare status (owner-reported):** account registration only. **Not authorized:** bucket creation, API credentials, paid resource provisioning, or any R2 upload. Signup ≠ G2.

This plan does **not** authorize implementation, cloud provisioning, real market-data persistence, orders, live trading, or merge until independent review accepts the amended plan and the owner explicitly authorizes the next step.

---

## 1. Objectives

1. **Minimal local storage** — a small SQLite operational journal only; no quote/candle warehouse on disk beyond bounded staging.
2. **Reliable historical replay** — versioned, provenance-complete Parquet rows that replay deterministically through the existing EventBus / replay engine (availability time + stable tie-break; no invented BBO, chains, or fills).
3. **Efficient cloud storage** — batched, compressed Parquet in private R2 behind commit manifests; no unbounded small objects; cost estimated from current official pricing before G2.
4. **Complete hot-path isolation** — storage never participates in critical EventBus fanout; owner-loop nonblocking analytics tap with independent queues; CPU/compression/IO off the trading/ingest loop; operational journal on its own fail-closed durable lane.
5. Cumulative Phase 0–2 offline suites stay green; observational vs strict temporal semantics unchanged.
6. **Default-deny rights fence from subphase 3A onward** across every sink; synthetic-only until G1; R2 only after separate G2 authorization.

---

## 2. Non-goals (Phase 3)

- Live order submission, live trading, or weakening risk limits.
- Paid inference, agents, NautilusTrader, CatBoost, or LightGBM.
- Using a slow analytics **subscriber** on the critical EventBus fanout (see §4.5 / Finding 1).
- Silent relaxation of observational vs strict temporal semantics; quote-change baselines stay diagnostic-only.
- Quote-based fill simulation claiming executable historical PnL without point-in-time BBO/as-of evidence (G3).
- Broad multi-symbol production collection or continuous unauthorized market-data harvesting.
- Creating Cloudflare buckets/credentials from account signup alone.
- Guaranteeing the ~$2/month cloud cost.
- Waiving the original rights gate by calling a synthetic foundation “production-ready.”

---

## 3. Mandatory preconditions and carry-forward gates

Inherited from Phase 2 ([PROGRESS.md](PROGRESS.md), [comment 7744231223](https://github.com/heyronith/options/pull/2#issuecomment-7744231223)) and amended per [comment 7744351599](https://github.com/heyronith/options/pull/3#issuecomment-7744351599).

| Gate ID | Gate | Blocks |
|---|---|---|
| G1 | Retention / usage / derived-use rights verified and recorded (scope-specific; include expiration/revocation) | Any **real** market-data persistence to any sink |
| G2 | Explicit owner approval to create R2 bucket/API credentials **and** cost verification from current official pricing | Bucket/credential creation; any R2 network use beyond an explicitly authorized G2-only synthetic connectivity test |
| G3 | Historical BBO / provider as-of chain evidence | Quote-based fill claims or executable historical evaluation |
| G4 | Provider currency uncertainty acknowledged in APIs/docs | Claiming executable freshness from observational pairs alone |
| G5 | Wider contract metadata / calendar / admission validation | Expanding stored universes beyond reviewed scopes |
| G6 | Sustained multi-session reliability evidence (when authorized) | Production-readiness / continuous monitoring claims |
| G7 | Live risk monitoring design; live orders remain disabled | Any live trading path |

### 3.1 Rights fence (Finding 5) — active from 3A–3D, not deferred to 3E

- **Default deny** for all `real` and `unknown` provenance on **every** sink: SQLite, Parquet, logs, temp files, DuckDB spill, staging, derived datasets, crash dumps.
- **Synthetic acceptance** requires provenance from a **trusted fixture/path** (signed test factory or allowlisted synthetic producer), not a free-form `data_quality=synthetic` label on untrusted input.
- Fence code and tests ship in **3A** and remain enforced through 3D; 3E records G1 evidence and may unlock narrowly scoped real writes — it does not introduce the fence for the first time.
- **G1 verification work may proceed now** (documentation/legal review) and is not contingent on implementing storage first.
- **Separate tracks:**
  - **G2-only:** synthetic R2 adapter/connectivity test (after explicit owner authorization to create credentials/bucket for that test) — uploads only trusted synthetic objects; still no real market data.
  - **G1+G2:** real persistence/collection — still requires per-session owner authorization for any authenticated Webull read; real writes remain disabled until both gates and session approval clear.
- Cloudflare account signup (already done) is **not** G2 and does **not** authorize bucket or API credential creation.

### 3.2 Two completion bars (never conflate)

| Bar | Meaning |
|---|---|
| **Phase 3 synthetic foundation** | 3A–3D (+ optional G2-only synthetic R2 connectivity) accepted; replayable synthetic history; rights fence proven; hot-path isolation proven. Original G1 **not** waived. |
| **Phase 3 real-persistence readiness** | Synthetic foundation **plus** G1 (and G2 if cloud used for real objects) recorded; still not live trading or fill certification. |

---

## 4. Target architecture

```text
  Webull ingest ──► MarketRuntime (Phase 2)
  (observational)     snapshot / measure / candles
                           │
           ┌───────────────┼───────────────────────────────┐
           │ owner loop    │                               │
           │ (critical)    │ nonblocking analytics tap     │
           ▼               ▼                               │
     Risk / paper    AnalyticsTap.try_enqueue()            │
     OMS (later)     (never awaits disk/compress/R2)       │
           │               │                               │
           │               ▼                               │
           │        Independent bounded analytics queue    │
           │        + gap / drop / coalesce counters       │
           │               │                               │
           │               ▼                               │
           │        Worker pool (CPU / compress / IO)      │
           │               │                               │
           │       ┌───────┴────────┐                      │
           │       ▼                ▼                      │
           │  Parquet batcher   (research only)            │
           │  → local staging / R2 under manifests         │
           │       │                                       │
           │       ▼                                       │
           │  DuckDB (separate process/thread; not hot)    │
           │                                               │
           ▼                                               │
     OperationalJournal lane (independent)                 │
     durable TX ack BEFORE dependent side effects          │
     fail-closed; NEVER drop critical records              │
                                                           │
     EventBus critical fanout ─────────────────────────────┘
     (risk/replay subscribers ONLY — no storage subscriber)
```

### 4.1 Minimal local SQLite (operational journal lane)

**Role:** operational durability only — not analytical history.

**Writer:** single authoritative process; WAL; tested `fsync` durability policy; migrations with version table; **DB/WAL byte-growth monitoring** with hard caps and free-space reserve (Finding 4).

**Initial tables:**

| Table | Purpose |
|---|---|
| `schema_migrations` | Applied migration IDs |
| `system_state` | Mode, generation markers, last checkpoint |
| `event_journal` | Compact operational events (no raw books) |
| `risk_decisions` | Schema stub for Phase 7 |
| `accounts` / `capital_reservations` | Schema stubs for Phase 7 |

**Lane semantics (Finding 1):** independent of the analytics queue. Durable transaction acknowledgement **before** any dependent side effect that assumes the record exists. Fail-closed if the journal is unavailable. **Never drop** critical operational records. Under disk pressure: refuse new dependent work; bounded shutdown/drain with explicit timeout and residual-risk reporting.

**Excluded:** high-volume quotes, full chains, candle warehouses, DuckDB spill files inside the SQLite file.

### 4.2 Versioned analytical schema (Finding 2)

Every persisted market-like row uses an explicit, versioned Arrow/Parquet schema. Required fields (names indicative; finalize in 3B):

| Field group | Contents |
|---|---|
| Identity | `dataset`, `schema_version`, `producer_version`, `run_id`, `clock_domain_id` |
| Contract / session | `session_date`, instrument identity, **contract terms effective as-of** (multiplier, right, strike as exact decimal, expiration, exercise, settlement) |
| Temporal UTC ns | `source_ns` (quote-change), `request_ns` (nullable for stream), `receipt_ns`, `available_ns`, `cutoff_ns` |
| Provider as-of | `provider_as_of_ns` **nullable** (Webull option snapshots: unavailable → null; never invented) |
| Stream lineage | `stream_generation`, `state_generation`, `polling_revision` as applicable |
| Prices / sizes | Exact **decimal** (or integer ticks) bid/ask/sizes — no binary floats |
| Observation class | `provenance` ∈ {`trusted_synthetic`, `real`, `unknown`} — fence uses this, not marketing labels alone |
| Reobservation | Either **retain** unchanged reobservations as first-class rows **or** encode explicit `observation_kind` / loss metadata when coalesced; silent loss forbidden |
| Candles | Interval start, OHLCV, `revision`, `availability_ns`, coverage flags |
| Gaps | Per-batch `gap_id` / coverage counters linking to journalled analytics drops |

**Replay rules:**

- Order by **`available_ns`** then a **stable tie-break** (`run_id`, sequence, symbol) — **never** quote-change / `source_ns` alone.
- Monotonic clock deltas are valid **only within the same `clock_domain_id`**; cross-domain mono comparisons are rejected.
- Replay feeds the **existing** EventBus / `ReplayClock` barrier semantics; distinguish **live enqueue** (nonblocking tap) from **replay processing** (deterministic ack barrier).
- **No invented** BBO, chains, or fills. Missing fields stay missing; `unknown` provenance cannot be upgraded to `real` or `trusted_synthetic` by writers.

### 4.3 Local Parquet publish (atomic) and R2 commit manifests (Finding 3)

**Local staging (required before any cloud):**

1. Write part file to temp path.
2. `fsync` file (and parent dir as required on macOS).
3. Validate schema + Parquet footer.
4. Compute content checksum (e.g. CRC32C or SHA-256).
5. Atomic `rename` into staging tree.
6. Append/replace an idempotent **commit manifest** (catalog) that lists object key, checksum, schema_version, row counts, partition, producer run_id.
7. Readers (DuckDB, replay loaders) consume **committed manifests only** — never raw directory globs of uncommitted parts.

**R2 (no atomic rename):**

- **Immutable object keys** (content-addressed or run/part UUID); never overwrite a key after success.
- Upload part → verify checksum/schema/footer via head/get as designed → only then publish/update **commit manifest** (versioned or conditional write; **single publisher** per catalog prefix).
- Readers use manifests, not `ListObjects` globs of `*.parquet`.
- **Recovery:** detect ambiguous upload / partial publish; refuse readers until resolved; orphan cleanup job; duplicate prevention via idempotent manifest entries and immutable keys.
- Local path tests cover `fsync` + atomic rename; R2 path tests cover partial upload, duplicate commit attempts, and orphan detection (synthetic objects only when G2-only test authorized).

**Efficiency:** batch rows into sized parts (byte and row caps); avoid unbounded tiny objects; estimate Class A/B ops + storage from **current official Cloudflare R2 pricing** before requesting G2.

### 4.4 DuckDB (research / replay assist — off hot path)

- Separate process or worker threads only; **never** on MarketRuntime asyncio loop or risk path.
- Hard caps: memory_limit, temp/spill directory byte cap, thread count (Finding 4).
- Local reads via manifest → file list; remote reads only after G2 against committed manifests.
- Reproducible scripts under `research/`; pinned DuckDB version.
- Tests: query contention must not stall ingest/risk loops (separate processes preferred).

### 4.5 Hot-path isolation and analytics tap (Finding 1)

**Problem:** existing `EventBus._enqueue` fails **all** delivery if **any** subscriber queue is full. `MarketRuntime` currently publishes nothing to the bus. A storage subscriber on critical fanout would couple analytics backpressure to risk/replay.

**Required design:**

1. **Do not** register storage as an EventBus subscriber on the critical fanout used by risk/replay.
2. Provide an **owner-loop nonblocking analytics tap/bridge** invoked from the runtime/owner loop after a successful observational sample (or from an explicit adapter in tests): `try_enqueue(snapshot) -> Accepted | DroppedGap | Closed`.
3. Tap uses an **independent bounded queue** with explicit **gap accounting** (sequence holes, coalesce counters). Overflow must not raise into or fail critical bus delivery.
4. **Isolate** compression, checksumming, Parquet encode, disk, and R2 IO onto worker threads/processes; the owner loop only pays for a bounded memory copy / enqueue.
5. **Operational journal** remains a **separate lane** (§4.1): durable ack before dependent side effects; fail-closed; never drop critical records; not multiplexed through the analytics drop policy.
6. **Tests (mandatory):** analytics queue full; slow writer; worker crash; disk full — while **critical EventBus delivery, risk checks, and MarketRuntime progress continue**. Replay ack semantics remain deterministic. Live tap enqueue ≠ replay barrier processing.

---

## 5. Resource budgets and pressure (Finding 4)

Owner disk constraint: treat local capacity as scarce.

| Resource | Control |
|---|---|
| Analytics queue | Max items **and** max bytes |
| Batch buffer | Max bytes / rows before forced publish or gap |
| Local staging / cache | Hard byte cap + free-space reserve |
| SQLite DB + WAL | Growth monitors; vacuum/checkpoint policy; fail-closed at cap |
| DuckDB spill / temp | Dedicated capped directory; queries fail closed at cap |
| Shutdown | Bounded drain timeout; report undrained analytics gaps; journal must reach consistent checkpoint or refuse restart of dependent modes |

**Latency evidence (implement after plan acceptance):** measure baseline vs storage-enabled **p50/p95/p99** owner-loop and enqueue latency; document resource budgets in PROGRESS.md. Tests include slow/failing local disk, slow/failing cloud (when G2-only harness exists), and DuckDB query contention.

**Cost:** batch aggressively; estimate request counts, stored bytes, and retention against **current official R2 prices** before G2. The **~$2/month** figure remains a planning target, not a guarantee.

---

## 6. Integration with existing core and Webull pipeline

### 6.1 Cumulative regression suite (every Phase 3 PR)

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv pip check
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python -m optionsbeta.market_data.probe   # expect disabled
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

Assert unchanged offline defaults: `offline_replay`, mock broker, settled cash, no leverage, single position, 5% caps, long-only, no overnight, `order_submission_enabled=False`, `live_trading_enabled=False`.

### 6.2 Cumulative isolation and replay tests (after plan acceptance)

| Test focus | Intent |
|---|---|
| Analytics queue full / slow writer / worker crash | Critical bus + runtime + risk continue; gaps accounted |
| Operational journal fail-closed | Dependent side effects blocked; no silent drop of critical records |
| Trusted-synthetic vs label-only | Fence rejects unlabeled / unknown provenance on all sinks |
| Manifest-only reads | Uncommitted parts invisible to DuckDB/replay loaders |
| Local fsync + atomic rename | Crash mid-publish leaves prior manifest consistent |
| R2 partial publish (synthetic, G2-only when authorized) | Orphans detectable; duplicates prevented; readers wait for manifest |
| Replay ordering | `available_ns` + stable tie-break; mono deltas confined to `clock_domain_id` |
| Byte caps / free-space reserve | Pressure and bounded shutdown behavior |
| Latency budgets | Baseline vs storage-enabled loop/enqueue p50/p95/p99 recorded |
| Phase 2 temporal invariants | No timestamp rewrite; quote-change not promoted to decision gate |

### 6.3 Authenticated collection

- Still **per-session owner approval** only.
- No authenticated Webull collection for persistence until G1 (+ G2 if landing in R2) and explicit authorization.
- Aggregate redacted diagnostics in Git only; no raw books/IDs/tokens.

---

## 7. Proposed subphases

| Subphase | Work | Acceptance | Cloud / rights |
|---|---|---|---|
| **3A** | Minimal SQLite operational lane + **rights fence module** (default deny) + byte/WAL caps | **DONE** (PR #4 scoped + PR #5) | Synthetic / trusted fixtures only |
| **3B** | Versioned Parquet schemas (Finding 2) + local atomic writer + manifests + trusted synthetic fixtures | **DONE** | Synthetic only |
| **3C** | Owner-loop **AnalyticsTap** + independent queue + worker isolation + MarketRuntime synthetic adapter; **not** an EventBus storage subscriber | **DONE** | Synthetic only |
| **3D** | DuckDB local manifest queries + replay loader through existing engine + latency/resource baseline | **DONE** | Synthetic only |
| **3E** | Record G1 scope-specific evidence (retention/derived use/expiration/revocation); narrow unlock path for real provenance | **REOPENED FOR PLAN REVIEW** (2026-12-16). G1 evidence file still unrecorded. See [PHASE3E_3F_REAL_PLAN.md](PHASE3E_3F_REAL_PLAN.md) | **G1** for real writes |
| **3F-synth** | Optional **G2-only** R2 adapter connectivity with **synthetic** objects | **DONE** — [PR #8](https://github.com/heyronith/options/pull/8) merged at accepted head `371a30f` (merge `71c0752`) | **G2 only** (no real data) |
| **3F-real** | Real persistence to local Parquet for targeted prospective collection | **REOPENED FOR PLAN REVIEW** (2026-12-16). Still blocked on 3E evidence, local-sink scope, and per-session auth. R2 real objects remain closed | **G1** + session auth; **G2** only if real R2 is later authorized |

3A–3D deliver the **synthetic foundation** bar. 3F-synth is accepted. 3E / 3F-real are reopened for independent plan review after the owner’s 2026-12-16 licensing confirmation. G1 is not waived. Real persistence remains default-deny until evidence is recorded, independently reviewed, and later unlocked by explicit owner action.

---

## 8. Module layout (proposed)

```text
src/optionsbeta/storage/
  __init__.py
  rights.py                 # default-deny fence; trusted synthetic factory hooks
  sqlite_store.py           # operational lane; caps; durable ack
  parquet_schemas.py        # versioned Arrow schemas (Finding 2)
  parquet_writer.py         # local fsync + atomic rename + checksums
  manifest.py               # idempotent commit catalog (local + R2)
  analytics_tap.py          # nonblocking owner-loop enqueue; gap accounting
  workers.py                # compression/IO process or thread pool
  r2_client.py              # optional; G2-gated
  duckdb_analytics.py       # research/replay assist; capped spill
  budgets.py                # byte caps, free-space reserve, pressure signals
tests/
  test_rights_fence.py
  test_sqlite_store.py
  test_parquet_writer.py
  test_manifest.py
  test_analytics_tap_isolation.py
  test_storage_runtime_integration.py
  test_replay_from_parquet.py
  test_duckdb_analytics.py
  test_resource_budgets.py
research/
  queries/
data/                       # gitignored; capped staging
```

Dependencies (pin after implementation authorization, ARM64/macOS verified): `pyarrow`, `duckdb`; S3-compatible client only when 3F-synth/real is authorized. Prefer `pyproject` extras so default offline installs stay lean.

---

## 9. Configuration and secrets

Defaults remain safe and storage-disabled:

```yaml
storage:
  enabled: false
  allow_real_market_persistence: false    # requires recorded G1 evidence
  rights_evidence_path: ""                # empty → deny real/unknown
  sqlite_path: data/operational.sqlite
  parquet_local_root: data/parquet
  budgets:
    analytics_queue_max_items: 1024
    analytics_queue_max_bytes: 33554432
    staging_max_bytes: 268435456
    sqlite_max_bytes: 67108864
    duckdb_spill_max_bytes: 268435456
    free_space_reserve_bytes: 1073741824
    shutdown_drain_timeout_ms: 5000
  r2:
    enabled: false                        # requires explicit G2 (not account signup)
    allow_synthetic_connectivity_test: false
    bucket: ""
    endpoint_url: ""
    # credentials via env names only after G2 authorization
  duckdb:
    threads: 2
    memory_limit: "2GB"
```

`.env.example` gains R2 key **names** only when G2 is authorized for implementation. Never print secrets; redact storage logs. CI must not hold R2 credentials by default.

---

## 10. Cost and operations

- Before G2: written estimate of storage bytes, Class A/B ops, and retention using **current official R2 pricing**; compare to ~$2/month planning target (not a guarantee).
- Prefer larger batched parts; lifecycle/orphan cleanup; retention allowlists.
- Monitoring (aggregates only): queue depth, gap/drop/coalesce counts, publish failures, journal busy timeouts, staging bytes, free space.

---

## 11. Acceptance criteria

### 11.1 Amended plan acceptance (this PR)

1. Independent re-review confirms Findings 1–5 are adequately specified.
2. No implementation, bucket, credentials, real persistence, orders, or merge from plan acceptance alone.

### 11.2 Phase 3 synthetic foundation (post-implementation PRs)

1. 3A–3D complete with trusted-synthetic-only evidence.
2. Rights fence default-deny tested on all sinks from 3A.
3. Analytics tap isolation tests pass; storage is not a critical EventBus subscriber.
4. Manifest-based local Parquet + deterministic replay through existing engine.
5. Resource caps and latency baselines recorded.
6. Cumulative Phase 0–2 suite green; G1 **not** marked resolved.

### 11.3 Phase 3 real-persistence readiness

1. Synthetic foundation met.
2. G1 scope-specific rights evidence recorded (expiration/revocation included).
3. If R2 used: G2 owner authorization for bucket/credentials + cost verification; synthetic connectivity proven before real objects.
4. Real writes still require per-session collection approval; no executable-fill claims without G3.
5. Live orders remain disabled.

---

## 12. Explicit stop conditions

Stop and re-review if:

- Implementation would attach storage to critical EventBus fanout or block owner-loop on IO.
- Rights documentation is insufficient or would be silently waived by “synthetic complete” language.
- Schema cannot represent provenance/as-of nullability without inventing fields.
- R2 publish lacks manifest/idempotent commit recovery.
- Disk/budget controls cannot enforce free-space reserve on the owner host.
- Cloudflare actions exceed reported signup (bucket/creds) without new owner authorization.
- Cumulative Webull ingestion or risk-default tests regress.

---

## 13. Requested re-review focus

1. **Finding 1:** analytics tap vs EventBus fanout; operational journal lane; isolation tests.
2. **Finding 2:** schema completeness; replay ordering; reobservation/loss encoding; clock domains.
3. **Finding 3:** local fsync/rename; R2 immutable keys + manifest commit; orphan/duplicate recovery.
4. **Finding 4:** byte caps, free-space reserve, latency budgets, batching/cost before G2.
5. **Finding 5:** fence from 3A; trusted synthetic path; G2-only synth R2 vs G1+G2 real; signup ≠ bucket auth; dual completion bars.

**Do not treat this amended plan as authorization to implement, create R2 resources, store real market data, place orders, or merge.**
