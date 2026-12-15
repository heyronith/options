# Phase 3 plan — hybrid storage, replay, and cumulative integration

**Status:** plan only — awaiting independent technical review. **No implementation in this PR.**  
**Base:** merged `main` after Phase 2 scoped completion (`3bcb4b3` / PR #2).  
**Owner architecture (approved for planning):** Cloudflare R2 (compressed historical Parquet) · DuckDB cloud queries · minimal local SQLite · asynchronous writers off the hot path · ~$2/month initial cloud budget estimate (not a cost guarantee).

This plan does **not** authorize cloud subscription setup, real market-data persistence, orders, live trading, or Phase 3 code until independent review accepts the plan and the owner explicitly authorizes implementation.

---

## 1. Objectives

1. Provide a durable **operational** journal (minimal SQLite) for accounts, risk decisions, system state, and (later) paper orders — without turning SQLite into a market-data warehouse.
2. Provide **analytical** historical storage as schema-versioned, partitioned, compressed **Parquet** datasets, with private **Cloudflare R2** as the intended durable home once rights and cost are verified.
3. Enable **DuckDB** research/replay queries against local synthetic Parquet and, later, R2 Parquet — never on the quote/order hot path.
4. Wire storage **asynchronously** from the existing core event bus and Webull `MarketRuntime` observational pipeline with explicit backpressure and fail-closed behavior.
5. Enforce **cumulative integration testing**: Phase 0–2 offline suites and observational invariants remain green; storage cannot regress ingestion readiness or risk defaults.
6. Keep **synthetic-only** persistence until retention/usage/derived-use rights are established; real Webull observations must not be written to disk or R2 before that gate passes.

---

## 2. Non-goals (Phase 3)

- Live order submission, live trading, or weakening risk limits.
- Paid inference, agents, NautilusTrader, CatBoost, or LightGBM.
- Silent relaxation of observational vs strict temporal semantics; quote-change baselines stay diagnostic-only.
- Quote-based fill simulation claiming executable historical PnL without point-in-time BBO/as-of evidence (still a carry-forward blocker).
- Broad multi-symbol production collection or continuous unauthorized market-data harvesting.
- Guaranteeing the ~$2/month cloud cost; estimate is planning-only pending owner-approved pricing verification.

---

## 3. Mandatory preconditions and carry-forward gates

Inherited from Phase 2 scoped completion ([PROGRESS.md](PROGRESS.md), [comment 7744231223](https://github.com/heyronith/options/pull/2#issuecomment-7744231223)). Phase 3 work is split into **synthetic-safe** vs **rights-gated** tracks.

| Gate ID | Gate | Blocks |
|---|---|---|
| G1 | Retention / usage / derived-use rights verified and recorded | Any real market-data persistence (local Parquet or R2) |
| G2 | Explicit owner approval for Cloudflare/R2 subscription + cost verification | Creating paid cloud resources; uploading anything to R2 |
| G3 | Historical BBO / provider as-of chain evidence | Quote-based fill claims or executable historical evaluation |
| G4 | Provider currency uncertainty acknowledged in APIs/docs | Claiming executable freshness from observational pairs alone |
| G5 | Wider contract metadata / calendar / admission validation | Expanding stored universes beyond reviewed scopes |
| G6 | Sustained multi-session reliability evidence (when authorized) | Production-readiness / continuous monitoring claims |
| G7 | Live risk monitoring design; live orders remain disabled | Any live trading path |

**Implementation rule:** Subphases 3A–3D may use **explicitly labeled synthetic** fixtures only. Subphases 3E–3F (real persistence / R2) require G1 and G2 satisfied and recorded in PROGRESS.md before code that can write real observations is merged.

---

## 4. Target architecture

```text
                    ┌─────────────────────────────┐
  Webull ingest ──► │ MarketRuntime (Phase 2)     │
  (observational)   │ snapshot / measure / candles│
                    └─────────────┬───────────────┘
                                  │ immutable snapshots / events
                                  ▼
                    ┌─────────────────────────────┐
                    │ EventBus (Phase 1)          │
                    │ bounded queues, backpressure│
                    └──────┬──────────────┬───────┘
                           │              │
              hot path     │              │ async analytics path
              (no disk I/O)│              ▼
                           │     ┌────────────────────────┐
                           │     │ StorageDispatcher      │
                           │     │ coalesce + drop policy │
                           │     └─────────┬──────────────┘
                           │               │
                           │       ┌───────┴────────┐
                           │       ▼                ▼
                           │  ParquetWriter     SQLiteStore
                           │  (async batch)     (single writer)
                           │       │                │
                           │       ▼                ▼
                           │  local staging     operational DB
                           │  and/or R2         (minimal)
                           │       │
                           │       ▼
                           │  DuckDB research / replay
                           ▼
                    Risk / paper OMS (later phases)
```

### 4.1 Minimal local SQLite (operational)

**Writer:** single authoritative process; WAL mode; tested durability policy; migrations with version table.

**Initial tables (Phase 3):**

| Table | Purpose |
|---|---|
| `schema_migrations` | Applied migration IDs |
| `system_state` | Mode, generation markers, last checkpoint |
| `event_journal` | Compact operational events (no raw books) |
| `risk_decisions` | Reserved for Phase 7; schema stub OK if unused |
| `accounts` / `capital_reservations` | Schema stubs compatible with Phase 7 |

**Explicitly excluded from SQLite in Phase 3:** high-volume quote ticks, full option chains, candle warehouses.

### 4.2 Parquet datasets (analytical)

PyArrow writers; Snappy or ZSTD compression; partition by `session_date` / `dataset` / optional `symbol` hash bucket. Atomic publish: write to temp object/file → validate footer/schema → rename or R2 multipart complete.

**Candidate datasets:**

| Dataset | Contents | Phase 3 source |
|---|---|---|
| `underlying_quotes` | Bid/ask/sizes + temporal provenance | Synthetic first; real only after G1 |
| `option_quotes` | Same + contract identity fields | Synthetic first; real only after G1 |
| `candles` | Validated M1 OHLCV | Synthetic first; real only after G1 |
| `feature_snapshots` | Stub schema for Phase 4+ | Optional empty schema |
| `ingest_diagnostics` | Aggregate counters only (redacted) | Allowed from authorized probes as aggregates |

Every row carries: UTC timestamp_ns, monotonic provenance fields where applicable, `data_quality` (`synthetic` \| `partial` \| `complete_fields`), schema_version, producer_version. Synthetic rows must be labeled; unmarked market-like rows are rejected.

### 4.3 Cloudflare R2

- Private bucket; least-privilege API tokens via local `.env` names only (never committed).
- Object key layout: `datasets/{name}/session_date=YYYY-MM-DD/.../part-*.parquet`.
- Server-side encryption as offered by R2; no public ACL.
- Local staging directory under ignored `data/` for offline development without R2.
- **No bucket creation or credential use in CI** without owner-approved secrets and G2.

### 4.4 DuckDB

- Read-only research connection patterns for queries.
- Direct `httpfs` / S3-compatible reads against R2 when G2 satisfied; local glob reads for synthetic.
- Never open DuckDB on the MarketRuntime asyncio hot path; queries run in worker threads or separate CLI/research processes.
- Reproducible query scripts under `research/` with pinned DuckDB version.

### 4.5 Asynchronous storage path

- `StorageDispatcher` subscribes to EventBus topics or receives explicit enqueue from a thin adapter fed by `MarketRuntime` observational views.
- Bounded queue; documented overflow policy (fail-closed for operational journal; coalesce/drop obsolete quote batches with gap counters for analytics).
- Critical operational state persists **before** side effects that depend on it (Phase 7+); Phase 3 proves the pattern with synthetic checkpoints.
- Writers must not block `snapshot()` / risk checks; measure enqueue latency separately from disk/R2 latency.

---

## 5. Integration with existing core and Webull pipeline

### 5.1 Cumulative regression suite (required every Phase 3 PR)

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv pip check
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python -m optionsbeta.market_data.probe   # expect disabled
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

Assert unchanged offline defaults: `offline_replay`, mock broker, settled cash, no leverage, single position, 5% caps, long-only, no overnight, `order_submission_enabled=False`, `live_trading_enabled=False`.

### 5.2 New cumulative integration tests (to implement after plan acceptance)

| Test focus | Intent |
|---|---|
| EventBus → StorageDispatcher backpressure | Overflow and close semantics under synthetic burst |
| MarketRuntime synthetic adapter → Parquet | Observational snapshots land with provenance; restart reads consistent |
| SQLite single-writer restart | Crash mid-transaction leaves consistent journal |
| DuckDB query reproducibility | Same Parquet set → identical aggregates |
| Hot-path isolation | Inject slow writer; `snapshot()` / replay barrier still meet offline SLOs |
| Rights fence | Config/flag prevents real observation enqueue until G1 recorded |
| Phase 2 temporal invariants | Storage must not rewrite timestamps or promote quote-change to decision gates |

### 5.3 Production-like validation (owner-authorized only)

- No authenticated Webull collection for storage until G1 + explicit owner authorization per attempt.
- If authorized later: aggregate diagnostics only in Git; no raw books/IDs/tokens.
- Cumulative: any storage-enabled probe must still report observational vs strict metrics without claiming executable currency.

---

## 6. Proposed subphases

| Subphase | Work | Acceptance | Rights |
|---|---|---|---|
| **3A** | SQLite store module, migrations, synthetic operational journal tests | Restart/crash tests; WAL; no secrets in DB | Synthetic only |
| **3B** | Parquet schemas + local atomic writer + synthetic fixtures | Schema versions; labeled synthetic; partition layout | Synthetic only |
| **3C** | StorageDispatcher + EventBus/MarketRuntime synthetic integration | Bounded queue; hot-path isolation tests; cumulative Phase 2 suite green | Synthetic only |
| **3D** | DuckDB local query helpers + reproducible research scripts | Golden aggregates; no network | Synthetic only |
| **3E** | Rights verification package + config fence + PROGRESS evidence | G1 documented; code path refuses real writes without flag+evidence | **G1 required** |
| **3F** | R2 adapter (S3-compatible), cost note, DuckDB remote read | Owner-approved credentials in local env only; upload/list/get of **synthetic** objects first; then real only if G1+G2 | **G1+G2** |

Subphases 3A–3D may be one or more PRs after plan acceptance. 3E–3F must not be implemented before gates clear.

---

## 7. Module layout (proposed)

```text
src/optionsbeta/storage/
  __init__.py
  sqlite_store.py          # single writer, migrations
  parquet_schemas.py       # versioned Arrow schemas
  parquet_writer.py        # local atomic publish
  r2_client.py             # optional; behind G2
  dispatcher.py            # async enqueue / backpressure
  rights.py                # fence: refuse real persistence without evidence
  duckdb_analytics.py      # research helpers (not hot path)
tests/
  test_sqlite_store.py
  test_parquet_writer.py
  test_storage_dispatcher.py
  test_storage_runtime_integration.py
  test_duckdb_analytics.py
  test_rights_fence.py
research/
  queries/                 # reproducible DuckDB SQL
data/                      # gitignored local staging
```

Dependencies (to pin after review, ARM64/macOS verified): `pyarrow`, `duckdb`, and a minimal S3-compatible client only when 3F is authorized. Prefer adding extras in `pyproject.toml` so the default offline install stays lean until storage extra is opted in.

---

## 8. Configuration and secrets

Extend config with a `storage:` block (defaults safe):

```yaml
storage:
  enabled: false
  allow_real_market_persistence: false   # requires G1 evidence path
  sqlite_path: data/operational.sqlite
  parquet_local_root: data/parquet
  r2:
    enabled: false                       # requires G2
    bucket: ""
    endpoint_url: ""
    # credentials via env names only — see .env.example
  duckdb:
    threads: 2
    memory_limit: "2GB"
```

`.env.example` gains R2 key **names** only when 3F is approved for implementation. Never print secrets; redact storage logs.

---

## 9. Cost and operations

- Document measured R2 storage/class A/B operation estimates before enabling `r2.enabled`.
- Planning budget **~$2/month** is an estimate, not a guarantee.
- Retention policy knobs: session count, dataset allowlist, automatic purge of local staging.
- Monitoring: writer queue depth, drop/coalesce counters, publish failures, SQLite busy timeouts — aggregate only.

---

## 10. Acceptance criteria for Phase 3 completion

1. Independent review accepted this plan; owner authorized implementation.
2. 3A–3D merged with synthetic-only evidence; cumulative Phase 0–2 tests pass on every PR.
3. G1 satisfied and recorded before any real observation can be persisted; automated fence tested.
4. G2 satisfied before any R2 resource creation or real credentialed upload path is enabled.
5. DuckDB can reproduce aggregates from synthetic Parquet locally; remote read demonstrated only after G2 (synthetic objects first).
6. No hot-path blocking I/O in MarketRuntime snapshot/measure paths under fault-injection tests.
7. PROGRESS.md lists exact commands, versions, rights evidence links, cost notes, and remaining uncertainties (as-of, BBO, universe scope).
8. Still no orders, live trading, or claim of executable historical fills without G3.

---

## 11. Explicit stop conditions

Stop and re-review if:

- Rights documentation is insufficient or contradicts intended Parquet/R2 retention.
- Storage work requires weakening observational gates or inventing as-of fields.
- Cloud cost or entitlement changes invalidate the hybrid design.
- Cumulative Webull ingestion or risk-default tests regress.
- Any path would persist real market data before G1.

---

## 12. Requested review focus

Independent reviewers should specifically judge:

1. Adequacy of the G1/G2 fence relative to “no real persistence until rights.”
2. Whether SQLite scope stays minimal enough vs Parquet/R2 split.
3. Completeness of cumulative integration tests with EventBus + MarketRuntime.
4. Risk that DuckDB/R2 clients leak onto the hot path.
5. Whether subphase ordering (synthetic → rights → R2) is enforceable in CI and config.
6. Any missing blocker from Phase 2 carry-forward gates.

**Do not treat publication of this plan as authorization to implement, subscribe to Cloudflare, or store real market data.**
