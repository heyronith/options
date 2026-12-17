# Workstream A plan — reopen Phase 3E and 3F-real

**Status:** independently accepted as a plan at [PR #15 comment 7791190343](https://github.com/heyronith/options/pull/15#issuecomment-7791190343) on exact head `72fd5b4928d44cef196a6dc35b94d17292b12ed0`, subject to binding implementation requirements. This consolidated revision records those requirements. Implementation is not authorized until this consolidated head is independently accepted and the owner authorizes implementation.
**Base:** `main` at `994f0218a626702e700186e490248a98d8e65a45`.
**Owner authorization:** [docs/OWNER_AUTHORIZATION_2026-12-16.md](docs/OWNER_AUTHORIZATION_2026-12-16.md).
**Sequence:** [docs/REMAINING_ARCHITECTURE_SEQUENCE.md](docs/REMAINING_ARCHITECTURE_SEQUENCE.md).
**Defaults:** `offline_replay`, mock broker, forecasting/pricing off, `risk_free_rate=null`, Kronos-mini / Chronos-2, storage/R2/orders/live/real persistence off.

This plan reopens deferred 3E and 3F-real. It does not mark G1 satisfied, enable real persistence, start a collection session, enable R2, or submit orders.

---

## 1. Why this workstream

Phases 3A–3D and 3F-synth built a default-deny synthetic storage foundation. The owner confirmed licensing resolution and approved targeted prospective retention instead of purchasing historical options quotes.

3F-real produces the accumulating prospective dataset that later replay and paper research will use. Until that dataset exists, empirical reports state insufficient sample. Engineering acceptance does not wait for that dataset.

Accepted forecasting and pricing algorithms are not reopened.

---

## 2. Current fences

| Fence | Current behavior |
|---|---|
| Config | `allow_real_market_persistence=true` is rejected |
| Rights fence | `Provenance.REAL` always denied until 3E |
| Writer authority | Process-local lock only; OS exclusive ownership not yet enforced |
| Publisher/catalog | Singleton construction not yet enforced; readers still construct publishers |
| Option schema | Schema v1 lacks observed IV, Greeks, volume, open interest, last, last-trade time |
| Collection | Authenticated Webull validation requires per-attempt owner approval |
| G3 | Historical ticks/bars are not historical BBO |
| G5 | Reviewed scope remains dated AAPL monthly |

---

## 3. Non-goals

- Inventing G1 fields or committing agreements, credentials, or raw market data.
- R2 real objects or other paid services.
- Historical ticks/bars as BBO or as a backfill.
- Fabricated quotes, IV, Greeks, timestamps, or as-of stamps.
- Hot-path blocking I/O, multiprocess writers, live orders.
- Automatic contract-scope expansion or roll beyond reviewed dated AAPL monthly.
- Treating G1 as an engineering blocker.
- Requiring a collection session before collector engineering can be accepted.

---

## 4. Acceptance layers — no circular gates

| Layer | Requirement |
|---|---|
| Plan ACCEPT | This consolidated head |
| Engineering ACCEPT | Fixture-only parser, OS ownership, schema v2, bounded writer, replay capture, retention/recovery tests. G1 evidence and sessions are not required |
| Evidence ACCEPT | Owner-supplied G1 file recorded outside git and independently reviewed |
| Implementation ACCEPT | Exact collector/persistence head reviewed after engineering, with evidence binding if the runtime changed |
| Session authorization | Separate owner approval for that bounded read-only session |
| First-session ACCEPT | Redacted session report after the authorized run |

G1 missing fields remain an **activation** blocker. Fixture engineering proceeds before evidence arrives.

---

## 5. G1 recording protocol

3E records evidence. It does not invent exhibit language.

After engineering ACCEPT, when the owner supplies fields, 3E writes the evidence file **outside git**. Required fields remain those in [G1_OWNER_EVIDENCE_PACKAGE.md](docs/G1_OWNER_EVIDENCE_PACKAGE.md): marker, scope, products, feeds, source, retention, derived_use, sinks (`local_parquet` only), effective/expires/review, revocation, source_docs, fail_closed.

Missing, expired, overdue-review, revoked, or mismatched-scope evidence denies real writes **and** real reads, including derived artifacts, manifests, catalogs, and staging.

Committed YAML stays `allow_real_market_persistence: false` at merge. Tests may use fixture evidence. Production unlock is a later explicit owner action.

---

## 6. Exclusive storage-root ownership

1. Acquire the OS exclusive lock **before any mutation**.
2. Hold that lock for the process lifetime, including recovery and retention.
3. Do not unlink or recreate a held lock file.
4. Fail closed on ownership ambiguity, stale-lock uncertainty, or a second process/constructor.
5. In-process singleton writer publisher and catalog per resolved root.
6. Readers open verified committed paths and never construct a second writer.
7. Owner loop never waits on lock acquisition retry, writer fence, or catalog fsync.
8. Recovery of a dead holder requires an explicit path that verifies no live holder.

---

## 7. Targeted prospective collection

Read-only Webull OpenAPI. Not a trading loop.

### 7.1 Scope

- underlying: dated AAPL
- options: frozen five-contract research shortlist unless a later reviewed expansion
- contracts must be currently valid for the dated AAPL monthly series, session, and terms
- no automatic expansion or roll beyond independently reviewed scope

### 7.2 Fields

Persist only present fields. Missing stays null.

- underlying candles and quotes with Phase 2 timestamp provenance
- shortlisted option bid/ask/sizes
- observed IV and available Greeks when present
- diagnostic last/volume/open interest/last-trade time; not fill prices
- contract metadata and terms
- quote-change time, HTTP request start, receipt, availability, provider as-of if any, generation, revision, clock domain
- **replay capture:** immutable decision inputs, arrival/frame sequence, missingness, gaps, and chain/shortlist membership changes

`quote_time` is last bid/ask change, not provider-confirmed as-of. Reobservation preserves source timestamps. Future-leading stamps beyond 150 ms are rejected without rewrite.

Collection must support later exact as-of replay. Successful quote rows alone are insufficient. Unsupported replay cases and gaps are reported, not filled in.

### 7.3 Schema

Version option observations to nullable IV/Greeks/diagnostics. Schema v1 remains replayable. Theoretical marks never backfill observed fields.

### 7.4 Session protocol

A session requires plan ACCEPT, engineering ACCEPT, evidence ACCEPT, exact implementation ACCEPT, and explicit owner authorization for that session. Read-only, local sink, bounded duration, orders/live off. Git reports aggregates only. No raw values in logs or git.

---

## 8. Bounded asynchronous persistence

Reuse `AnalyticsTap`. Storage is not a critical EventBus subscriber.

- Owner loop enqueues an immutable snapshot and returns.
- Overflow is a recorded gap.
- Worker writes under exclusive ownership.
- Worker failures keep bounded exception diagnostics.
- Existing budgets remain: 1024 items / 32 MiB queue, 256 MiB staging, 64 MiB SQLite, 256 MiB DuckDB spill, 1 GiB free-space reserve, 5 s drain, 2048 rows / 8 MiB batch.
- DuckDB 2 threads / 2 GB.

---

## 9. Restart, integrity, retention, resources

| Check | Required result |
|---|---|
| Restart | Staging recovered or discarded from durable catalog/manifest; no duplicate identity; lock reacquired before mutation |
| Integrity | Checksums, schema, provenance, rights fail closed |
| Retention | Expiry/revocation enforced on writes **and** reads, including derived artifacts, manifests, catalogs, and staging. Unknown retention denies real access. Deletion logs counts only |
| Resources | Caps enforced; owner-loop latency measured under fixture load |
| Defaults | Merge leaves storage, real persistence, R2, forecasting, pricing, orders, and live disabled |

Local disk is the only 3F-real sink. No R2.

---

## 10. Modules and config

No new third-party dependency.

```text
src/optionsbeta/storage/
  rights.py
  root_lock.py
  records.py
  schemas_arrow.py
  collect.py
  retention.py
```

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

---

## 11. Implementation sequence after consolidated plan ACCEPT

Do not start until independent ACCEPT of this head and owner engineering authorization.

| Subphase | Work | Evidence |
|---|---|---|
| 3E-A | Fixture evidence parser; fail-closed expiry/review/revocation/scope | Missing evidence denies REAL |
| 3E-C | OS lock before mutation; singleton writer/catalog; reader split | Cross-process, held-lock, ambiguity tests |
| 3F-A | Schema v2; replay capture of frames, arrivals, membership, missingness | Gaps and unsupported replay reported |
| 3F-B | Bounded async path, still default-deny without unlock | Owner loop does not wait |
| 3F-C | Retention/read+write fences, restart, integrity, resource tests on fixtures | Caps, drain, checksum, and retention fail closed |
| 3E-B | Record owner-supplied evidence outside git when supplied | No invented clauses |
| 3F-D | First authorized session only after engineering, evidence, implementation ACCEPT, and per-session approval | Aggregates only |
| 3F-E | Cumulative regression and independent review | Defaults off |

3E-B is not required for 3E-A/3E-C/3F-A–C engineering ACCEPT.

---

## 12. Acceptance criteria

Engineering ACCEPT requires ownership, fixture parser/collector, schema v2, replay capture, bounded persistence, retention on reads and writes, and defaults off.

Activation ACCEPT additionally requires recorded G1 evidence and exact implementation review.

Not accepted: invented evidence, public FAQ as retention rights, a session without per-session authorization, synthetic rows described as real, one session described as production certification, R2, or orders.

---

## 13. Validation

Plan validation: lock check, offline suite, scan, defaults unchanged. Later implementation also runs the weighted suite. Collection measurements are recorded separately from engineering tests.

---

## 14. Stop conditions

Stop if evidence would be invented, ownership cannot fail closed, collection would exceed reviewed AAPL monthly scope, storage would block the owner loop, R2 is required, or any path would submit orders or skip independent acceptance.

No implementation, collection, or persistence unlock in this plan PR.
