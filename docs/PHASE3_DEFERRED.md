# Phase 3 deferred requirements (pre–Phase 4)

**Status:** mandatory gates before claiming complete Phase 3 synthetic foundation or starting Phase 4.  
**Scoped merge (PR #4):** disabled synthetic storage **development foundation only** — not full 3A–3D acceptance.  
**Follow-up branch:** `phase-03-deferred-correctness-replay` (A/B in progress; **C decision-frame replay still open**).  
**Authority:** independent scoped acceptance [comment 7749021035](https://github.com/heyronith/options/pull/4#issuecomment-7749021035); owner merge authorization for that reduced scope.

Defaults remain: `storage.enabled=false`, `allow_real_market_persistence=false`, R2 off, orders/live off. G1 open. G2 signup only.

---

## Accepted in PR #4 (do not re-litigate)

- Disabled synthetic Parquet/SQLite/DuckDB paths with default-deny real unlock absent
- Owner-loop `PendingCapture` (no catalog fsync); worker partitioned publish
- Payload-bound seals on market sinks; operational journal/state seals
- Partial-overlap dedup; identity rebuild from committed manifests on fresh open
- Provenance-aware **event-envelope** reconstruction + availability-ordered bus replay
- Hot-path isolation tests with critical bus stand-ins; diagnostic latency samples only

**Do not claim:** complete rights-origin enforcement, durable worker accounting under sustained load, or full MarketRuntime snapshot equivalence.

---

## Follow-up PR scope (single bounded PR — no feature expansion)

One PR completes these correctness and replay residuals. No Cloudflare/R2, no real persistence, no authenticated Webull, no orders, no Phase 4.

### A. Origin / rights boundary

| ID | Requirement |
|---|---|
| A1 | Restrict capture/producer entry to trusted synthetic runtime/fixture paths; reject arbitrary mappings merely labeled `trusted_synthetic` |
| A2 | Regression: **actual real/unknown observation content** relabeled as synthetic is rejected (not only `provenance="real"` string tests) |
| A3 | Keep real unlock absent; fixtures-only until G1 |

### B. Publisher / worker durability accounting

| ID | Requirement |
|---|---|
| B1 | Single publisher/worker ownership; after ambiguous post-manifest failure, invalidate/rebuild identity **before further writes** on the same publisher (not only on fresh open) |
| B2 | Preserve per-partition committed vs failed vs durable-pressure counts through raise paths; AnalyticsTap must not treat entire batch as dropped when earlier partitions committed |
| B3 | Resource headroom / recovery path sufficient for sustained **synthetic** collection (still no real/cloud) |

### C. Decision-frame replay (mandatory pre–Phase 4)

| ID | Requirement |
|---|---|
| C1 | Explicit replay of sampled decision frames: cutoff, source/receipt/request/availability, pair grouping |
| C2 | Missing / gap / invalidated / clock-fault / reconnect frames — no invented metadata |
| C3 | Candle revision lineage as **same-interval correction**, not generation-as-proxy alone; changed-candle case |
| C4 | Identical synthetic MarketRuntime snapshot results for stock/options/candles including no-pair and reconnect; no lookahead; receipt ≠ replay availability preserved |

### Out of scope for the follow-up

- G1 resolution, G2/R2 provisioning, real market-data persistence
- Authenticated Webull sessions, orders, live trading, Phase 4 design expansion
- Unrelated refactors or new storage architecture

---

## Completion bar

| Bar | When |
|---|---|
| Scoped foundation (PR #4) | Merged; storage disabled; residuals documented |
| Phase 3 synthetic foundation (full) | Follow-up PR independently reviewed and accepted for A–C |
| Real-persistence readiness | Full synthetic bar **plus** G1 (and G2 if cloud) — separate authorization |
