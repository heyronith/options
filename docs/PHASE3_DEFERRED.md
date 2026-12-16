# Phase 3 deferred requirements (pre–Phase 4)

**Status:** follow-up PR implements A–C synthetic foundation residuals for independent review.  
**Scoped merge (PR #4):** disabled synthetic storage **development foundation only** — not full 3A–3D acceptance.  
**Follow-up branch:** `phase-03-deferred-correctness-replay` ([PR #5](https://github.com/heyronith/options/pull/5)).  
**Review clarifications:** [comment 7749939381](https://github.com/heyronith/options/pull/5#issuecomment-7749939381); HOLD fixes [comment 7751041740](https://github.com/heyronith/options/pull/5#issuecomment-7751041740).

Defaults remain: `storage.enabled=false`, `allow_real_market_persistence=false`, R2 off, orders/live off. G1 open. G2 not provisioned.

---

## Accepted in PR #4 (do not re-litigate)

- Disabled synthetic Parquet/SQLite/DuckDB paths with default-deny real unlock absent
- Owner-loop `PendingCapture` (no catalog fsync); worker partitioned publish
- Payload-bound seals on market sinks; operational journal/state seals
- Partial-overlap dedup; identity rebuild from committed manifests on fresh open
- Provenance-aware **event-envelope** reconstruction + availability-ordered bus replay
- Hot-path isolation tests with critical bus stand-ins; diagnostic latency samples only

---

## Follow-up PR scope (PR #5 — A–C)

### A. Origin / rights boundary

| ID | Requirement | Status |
|---|---|---|
| A1 | Restrict capture/producer entry to trusted synthetic runtime/fixture paths | Done |
| A2 | REAL/UNKNOWN observation content relabeled as synthetic rejected (fingerprint denylist) | Done |
| A3 | Keep real unlock absent; fixtures-only until G1 | Done |

### B. Publisher / worker durability accounting

| ID | Requirement | Status |
|---|---|---|
| B1 | Same-publisher identity rebuild after post-manifest failure | Done |
| B2 | Per-partition committed vs failed vs durable-pressure counts | Done |
| B3 | Sustained synthetic publish under budgets; unique identities | Done |

### C. Decision-frame replay (mandatory pre–Phase 4)

| ID | Requirement | Status |
|---|---|---|
| C1 | Frame captures **all** admitted pairs + expected/missing at one cutoff (incl. zero pairs) | Done |
| C2 | Missing / gap / clock-fault / reconnect frames; missing refs **invalidate** evaluation | Done |
| C3 | Candle revision from same-interval **content digest**, not generation alone | Done |
| C4 | Independent reconstruction vs live `measure()` outputs; frame_seq order; no lookahead | Done |

### Out of scope for PR #5

- G1 resolution, G2/R2 provisioning, real market-data persistence
- Authenticated Webull sessions, orders, live trading, Phase 4
- Unrelated refactors or new storage architecture

Owner packages prepared in parallel (no provisioning):

- [G1_OWNER_EVIDENCE_PACKAGE.md](G1_OWNER_EVIDENCE_PACKAGE.md)
- [G2_R2_SETUP_PACKAGE.md](G2_R2_SETUP_PACKAGE.md)

---

## Completion bar

| Bar | When |
|---|---|
| Scoped foundation (PR #4) | Merged; storage disabled; residuals documented |
| Phase 3 synthetic foundation (full) | PR #5 independently reviewed and accepted for A–C |
| Real-persistence readiness | Full synthetic bar **plus** G1 (and G2 if cloud) — separate authorization |
