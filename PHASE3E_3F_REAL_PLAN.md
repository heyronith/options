# Workstream A plan — reopen Phase 3E and 3F-real

**Status:** submitted for independent architectural review. This document is not that review. Implementation is not authorized until the plan is independently accepted and the owner authorizes implementation.
**Base:** `main` at merge commit `994f0218a626702e700186e490248a98d8e65a45` after independently accepted Phase 5.
**Owner authorization:** [docs/OWNER_AUTHORIZATION_2026-12-16.md](docs/OWNER_AUTHORIZATION_2026-12-16.md).
**Defaults at plan submission:** `offline_replay`, mock broker, `forecasting.enabled=false`, `pricing.enabled=false`, `risk_free_rate=null`, Kronos-mini / Chronos-2, `storage.enabled=false`, `allow_real_market_persistence=false`, empty `rights_evidence_path`, R2 off, orders/live off.

This plan reopens deferred 3E and 3F-real. It does not mark G1 satisfied, enable real persistence, start a collection session, enable R2, submit orders, or start Phase 6 implementation.

Read-only source check for this plan: **2026-12-16**, against merged `main` at `994f021` and the then-current storage, config, and G1 documents. No new Webull calls, credentials, or agreement excerpts were used.

---

## 1. Why this workstream

Phases 3A–3D and 3F-synth built a default-deny synthetic storage foundation. The owner previously deferred 3E and 3F-real until licensing was resolved. The owner has now confirmed licensing resolution and approved targeted prospective retention for private research, instead of purchasing historical options quotes.

Architecture still requires:

```text
owner-supplied G1 evidence
  → fail-closed rights unlock
  → exclusive storage-root ownership
  → bounded async persistence
  → per-session authorized Webull collection
  → restart, integrity, retention, and resource verification
```

3F-real produces the accumulating prospective dataset that Phase 6 will later replay. Until that dataset exists, Phase 6 real-data evaluation reports insufficient sample and does not promote a strategy.

---

## 2. Current fences this plan must not silently waive

| Fence | Current behavior |
|---|---|
| Config | `StorageConfig.real_persistence_stays_off` rejects `allow_real_market_persistence=true` |
| Rights fence | `RightsFence.allow_persist(Provenance.REAL, ...)` always raises `RightsDenied`; evidence path is ignored until 3E |
| Committed YAML | `storage.enabled=false`, `allow_real_market_persistence=false`, `rights_evidence_path=""` |
| Writer authority | Process-local reentrant lock per resolved root. Cross-process exclusivity is not yet an OS lock |
| Publisher/catalog construction | Replay and DuckDB helpers still construct `LocalParquetPublisher`. Singleton writer/catalog construction is not yet enforced |
| Option storage schema | `StoredOptionQuote` / `OPTION_SCHEMA` persist bid/ask/size and contract metadata. They do not yet persist observed IV, Greeks, volume, open interest, last, or last-trade time |
| Phase 2 views | Production views still do not expose last trade, volume, open interest, IV, or Greeks as trusted live scoring inputs |
| Collection | Authenticated Webull market-data validation still requires explicit owner approval per attempt. No persistent unauthorized collection |
| G3 | Historical Webull option ticks and bars are not historical BBO |
| G5 | Reviewed contract/calendar scope remains dated AAPL monthly until a later G5 review |

---

## 3. Non-goals

- Inventing G1 fields, agreement titles, retention windows, or entitlement products.
- Committing redacted agreements, account identifiers, credentials, or restricted market data.
- Enabling real R2 objects, new cloud spend, or any other paid service.
- Treating historical ticks/bars as BBO or as a backfill of the prospective dataset.
- Fabricating quotes, IV, Greeks, timestamps, or provider-confirmed as-of.
- Blocking the quote/order hot path on storage I/O.
- Multiprocess or multiwriter storage.
- Live or paper order submission.
- Phase 6/7/8 implementation.
- Changing risk limits, the 2 s gate, or CRR cash-ex-date eligibility.
- Expanding collection beyond reviewed dated AAPL monthly scope without a later G5 review.
- Contacting Webull support.

---

## 4. G1 recording protocol

3E records evidence. It does not discover new public-doc rights.

### 4.1 Owner confirmation already recorded

[docs/OWNER_AUTHORIZATION_2026-12-16.md](docs/OWNER_AUTHORIZATION_2026-12-16.md) records:

- licensing is owner-confirmed as resolved for reopening 3E / 3F-real
- personal single-user private research
- Webull exclusivity
- proposed local-only sink
- per-session collection approval
- no redistribution
- retention window not yet stated in a G1 evidence file

### 4.2 Evidence file

After independent plan ACCEPT and owner implementation authorization, 3E creates the evidence file **outside git** at the path later configured as `rights_evidence_path`. The file must contain every field in the G1 evidence contract:

- `G1_RIGHTS_EVIDENCE_RECORDED`
- `scope`
- `products`
- `feeds`
- `source`
- `retention`
- `derived_use`
- `sinks` (`local_parquet` only unless a later G2-real authorization exists)
- `effective_utc`
- `expires_utc` or `until_revoked`
- `review_by_utc`
- `revocation`
- `source_docs`
- `fail_closed`

Missing, expired, overdue-review, revoked, or mismatched-scope evidence denies real persistence. The marker alone is insufficient. Synthetic trusted paths remain independent of G1.

3E may add a tracked redacted stub that names only field presence and scope id. It must not copy exhibit text, account identifiers, or the marker into a tracked file unless the owner later authorizes that exact redacted stub for review.

### 4.3 Unlock sequence

```text
plan ACCEPT
  → owner implementation authorization
  → owner supplies redacted evidence fields
  → 3E records evidence outside git
  → independent 3E evidence review
  → owner ACCEPT of that evidence head
  → narrow real-write unlock remains default-off in committed YAML
  → later per-session collection authorization
```

Committed YAML stays `allow_real_market_persistence: false` at merge. Tests may construct an unlocked fence from a fixture evidence file. Production unlock requires a later explicit owner action after 3E ACCEPT.

---

## 5. Exclusive storage-root ownership

Owner-approved direction: one process owns one storage root, one writer, and one catalog.

Implementation after plan ACCEPT must enforce:

1. **OS exclusive lock** on the resolved parquet root, fail closed if another process holds the writer lock. A process-local `RLock` is not sufficient across processes.
2. **In-process singleton** construction of the writer publisher and catalog for that root. A second constructor for the same resolved root fails closed.
3. **Reader split:** DuckDB and replay readers open verified committed paths after writers drain. They do not construct a second writer publisher for a live root.
4. **Owner-loop isolation:** the owner loop enqueues and never waits on the writer fence, catalog fsync, or OS lock acquisition retry.
5. **Crash recovery:** a stale lock from a dead process is recoverable only through an explicit recovery path that verifies no live holder, then reopens the root. Ambiguous lock state fails closed.

This ownership work is a 3E/3F-real production requirement and a Phase 6 scoring-activation prerequisite.

---

## 6. Targeted prospective collection

Collection is read-only Webull OpenAPI. It is not a trading loop.

### 6.1 Initial scope

Stay inside previously reviewed Phase 2 observational scope unless a later G5 review expands it:

- underlying: dated AAPL
- options: the frozen five-contract research shortlist, or a later owner-approved shortlist no larger than the reviewed pilot unless G5 is independently reviewed
- session: regular session window already used by the Phase 2 pilot
- cadence: paced snapshot admission already implemented; no unbounded polling

Configured universe tickers remain the later research list. Real persistence beyond dated AAPL monthly is out of this workstream.

### 6.2 Fields

Persist only fields actually present on a validated observation. Missing stays null. Do not invent IV, Greeks, sizes, or timestamps.

| Dataset | Required contents |
|---|---|
| Underlying candles | Validated unadjusted RTH M1 OHLCV with start/end, session, instrument identity, receipt/availability, revision |
| Underlying quotes | Bid/ask/size when present, with the same timestamp provenance as Phase 2 |
| Option quotes | Shortlisted bid/ask/sizes, contract identity, multiplier/exercise/settlement when known |
| Option analytics | Observed `imp_vol` and available delta/gamma/theta/vega/rho when the snapshot supplies them; nullable otherwise |
| Option diagnostics | Last, volume, open interest, last-trade time when present. These remain diagnostic. They are not fill prices |
| Contract metadata | Instrument id, symbol, underlying, right, strike, expiration, multiplier, exercise style, settlement, terms effective time when known |
| Timestamps | Distinguish quote-change time, HTTP request start, receipt, processing availability, provider-confirmed as-of (usually unavailable), stream generation, polling revision, clock domain, and clock-uncertainty rejection |

Webull option `quote_time` is last bid/ask change. It is not provider-confirmed as-of. Identical BBO + `quote_time` on a new validated HTTP request is a reobservation: preserve source timestamps and refresh request/receipt provenance only. Source stamps that lead local receipt/now by more than 150 ms are rejected without rewriting timestamps.

### 6.3 Schema change

3F-real versions the option observation schema to add nullable observed IV, Greeks, volume, open interest, last, and last-trade time. Replay remains compatible with schema v1 rows. New fields are never backfilled from theoretical marks.

Phase 6 may later consume persisted IV/Greeks only as identity-bound observations. Collection itself does not promote those fields to trusted live scoring inputs until that later identity contract exists.

### 6.4 Session protocol

Each collection session requires:

1. independent ACCEPT of this plan
2. owner implementation authorization
3. 3E evidence recorded and independently accepted
4. explicit owner authorization for that session
5. read-only broker path, mock/paper defaults otherwise, orders/live disabled
6. local sink only
7. bounded duration and shortlist
8. redacted Git report: counts, gaps, queue depth, drop/coalesce, restart result. No raw books, account IDs, or tokens

A successful HTTP response is not provider-confirmed market freshness. Observational candidate policy remains 2 s freshness and 1 s skew.

---

## 7. Bounded asynchronous persistence

Reuse `AnalyticsTap`. Do not attach storage as a critical EventBus subscriber.

- Owner loop copies an immutable snapshot into a bounded queue and returns.
- Queue overflow is an explicit drop/gap, not silent overwrite of a decision frame.
- Worker writes Parquet, catalog, and manifest under exclusive writer authority.
- Worker failures record bounded exception type, message, and traceback.
- Inference, risk, and future order handling never wait on flush or fsync.
- Existing budgets remain the default caps: analytics queue 1024 items / 32 MiB, staging 256 MiB, SQLite 64 MiB, DuckDB spill 256 MiB, free-space reserve 1 GiB, shutdown drain 5 s, batch 2048 rows / 8 MiB.
- DuckDB stays 2 threads / 2 GB on the 24 GB M4 host.
- Resource exhaustion fails closed. It does not raise committed limits.

---

## 8. Restart, integrity, resource limits, retention

3F-real acceptance requires measured evidence, not claims:

| Check | Required result |
|---|---|
| Restart recovery | Incomplete staging is discarded or recovered from durable catalog/manifest; committed partitions remain readable; no duplicate identity |
| Integrity | Checksums, schema version, provenance, and seal/rights checks fail closed on mismatch |
| Exclusive root | Second process or second writer constructor is rejected |
| Resource limits | Queue/byte/free-space caps enforced; owner-loop latency measured under collection load |
| Retention | Partitions older than the recorded retention window are deleted or compacted. Unknown retention denies writes. Deletion is logged as aggregate counts only |
| Derived use | Forecast/pricing/replay readers honor `derived_use` bounds. Denied derived use still preserves raw retained rows only if retention itself is authorized |
| Defaults | Merge leaves storage, real persistence, R2, forecasting, pricing, orders, and live disabled |

Local disk is the only 3F-real sink in this plan. If later real R2 is requested, that is a separate G2-real authorization with a current official cost estimate. Signup is not bucket authorization.

---

## 9. Proposed modules

No new third-party dependency is proposed.

```text
src/optionsbeta/storage/
  rights.py              # 3E evidence parser and REAL unlock; fail closed
  root_lock.py           # exclusive OS lock and singleton publisher/catalog
  records.py             # schema v2 nullable IV/Greeks/diagnostics
  schemas_arrow.py
  collect.py             # session-bounded prospective capture adapter
  retention.py           # evidence-bound retention and compaction
```

Config proposal, still default-off:

```yaml
storage:
  enabled: false
  allow_real_market_persistence: false
  rights_evidence_path: ""
  collection:
    enabled: false
    sink: local_parquet
    session_max_seconds: 0
```

`collection.enabled=false` and `allow_real_market_persistence=false` remain required at merge. A later session may enable them only after the unlock sequence in §4.3 and explicit owner session authorization.

---

## 10. Implementation sequence after plan acceptance

Do not start this sequence until independent plan ACCEPT and explicit owner authorization.

| Subphase | Work | Evidence |
|---|---|---|
| 3E-A | Evidence parser, fail-closed expiry/review/revocation/scope checks, tracked redacted stub without exhibit text | Missing/expired/mismatched evidence denies REAL |
| 3E-B | Record owner-supplied evidence outside git; independent evidence review | All contract fields present; no invented clauses |
| 3E-C | Exclusive OS root lock and singleton publisher/catalog; reader split | Cross-process and double-construct tests fail closed |
| 3F-A | Schema v2 for nullable IV/Greeks/diagnostics; v1 replay compatibility | Missing fields stay null; theoretical marks never fill them |
| 3F-B | Bounded async real-row path through AnalyticsTap, still default-deny without unlock | Owner loop does not wait; overflow is a recorded gap |
| 3F-C | Retention, restart recovery, integrity, resource-limit tests on labeled synthetic and fixture-unlocked rows | Caps, drain, checksum, and retention fail closed |
| 3F-D | First authorized prospective session, only after 3E ACCEPT and per-session owner approval | Redacted aggregates only; no fabricated history |
| 3F-E | Cumulative Phase 0–5 regression, docs, independent review submission | Defaults remain off; orders/live/R2 off |

---

## 11. Acceptance criteria

Independent 3E / 3F-real review, if later requested, requires:

- G1 evidence recorded from owner-supplied documents, independently reviewed, fail-closed on missing/expired/revoked/mismatched scope
- no invented retention, products, or derived-use language
- exclusive root ownership and singleton publisher/catalog construction
- bounded async persistence that does not block inference, risk, or execution
- prospective collection of the fields in §6.2 with timestamp distinctions preserved
- restart recovery, integrity, resource limits, and retention verified
- historical ticks/bars not treated as BBO
- committed defaults still off
- no orders, no R2 real objects, no paid services

Not accepted:

- owner confirmation treated as a complete G1 file
- public FAQ treated as retention rights
- a collection session without per-session authorization
- synthetic rows described as real market data
- capacity or production-readiness claims from one session

---

## 12. Validation

Plan-PR validation:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
uv run --locked python scripts/scan.py
# defaults unchanged; no collection; no G1 evidence file in git
```

Later implementation, if authorized, also runs the weighted suite and records collection-session measurements separately from offline tests.

---

## 13. Parallelism and later phases

After plan ACCEPTs:

- 3E/3F-real engineering may proceed in parallel with Phase 6 synthetic engineering.
- Phase 6 real-data walk-forward waits for independently accepted 3F-real and accumulating prospective sessions.
- Phase 7/8 implementation remains gated on prior-phase ACCEPT.
- December 17 is an owner target. It does not waive review, evidence, or session gates.

---

## 14. Stop conditions

Stop and return to the owner if:

- required G1 fields cannot be populated from owner-supplied documents
- evidence would have to be invented
- exclusive root ownership cannot be enforced without multiprocess writers
- collection would exceed reviewed AAPL monthly scope without G5 review
- storage would block the owner loop
- R2 or another paid service is required to proceed
- any path would submit orders, enable live trading, or bypass independent acceptance

No 3E/3F-real implementation, collection, or persistence unlock in this plan PR.
