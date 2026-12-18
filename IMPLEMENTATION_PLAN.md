# Implementation plan — gated, evidence-driven

Start with Phase 0; no live trading. Work in order, commit or document checkpoints, and update PROGRESS.md. A passing unit test with synthetic data is not evidence of a predictive edge. Fail closed where a prerequisite is missing.

| Phase | Work | Acceptance criteria |
|---|---|---|
| 0 | Read architecture; inspect repo and environment; audit official Webull docs, SDK and model/library sources, licensing, ARM64 compatibility, permissions, data costs, API limits and available historical fields. | Written compatibility matrix with links, exact versions, verified/unverified distinctions, setup plan and blockers. No real credentials needed. |
| 1 | Scaffold typed configs, schemas, event bus, clock, mock/read-only broker adapter, test fixtures and dependency lock. | Offline tests run; secrets ignored; deterministic event replay; no live submission path enabled. |
| 2 | Build market data ingestion, quote/candle buffers, chain discovery/filtering, rate limit and stale-data handling. | Verified fixtures from documented or actual read-only API; replay matches snapshots; gaps and missing fields detected; synthetic data marked. |
| 3 | Minimal local SQLite operational journal; async Parquet writers to private Cloudflare R2 (compressed historical datasets); DuckDB queries against cloud Parquet; establish permitted data collection and historical coverage. Initial cloud budget estimate ~$2/month (planning only). | Transaction/restart tests, atomic publishes, schema migration, reproducible cloud queries, coverage report, data rights review, and cost verification. No hot-path blocking I/O. |
| 4 | Integrate Kronos and Chronos-2; benchmark local inference and compare simple forecasts. | Reproducible versioned outputs, no leakage, correct horizon alignment, CPU/MPS measurements, documented model limitations. |
| 5 | Integrate OpenGreeks and QuantLib; verify numerical accuracy, Greek units, dividends, American exercise and 0DTE time conventions; test joint scenarios. | Reference price tests, finite-difference checks, invalid inputs fail closed, scenario assumptions versioned. No probability claims without calibration. |
| 6 | Implement opportunity scoring and direct/structural forecast comparison; build historical replay and conservative simulated fill model. | Reproducible chronological walk-forward evaluation, cost-aware baselines and ablations, held-out test report. If no edge or no data, report and stop strategy promotion. |
| 7 | Implement capital ledger, position sizing, deterministic risk gates, order lifecycle, position manager and safety supervisor (paper/mock). | Atomic reservations, no overspend, no unsupported positions, no double orders, settlement and race-condition tests, recovery after failures. |
| 8 | Integrate complete paper execution loop, shadow trading with read-only market stream, operational monitoring. | End-to-end paper replay; reliable state reconciliation; no real orders; measured latency and costs; risk and data-quality report. |
| 9 | Independent review and decision on whether the project merits further development. | Document net expectancy and uncertainty, drawdown, realistic fills, model limitations, account constraints and all outstanding blockers. Live activation remains outside V1 and requires separate owner approval. |

## Phase 2 acceptance gates

The offline implementation is available on `phase-02-market-data`. The following tests use synthetic observations, including those that exercise real SDK request types and protobuf parsing. Authenticated evidence is tracked separately in [PROGRESS.md](PROGRESS.md).

| Subphase | Implemented boundary | Offline evidence |
|---|---|---|
| 2A | Bounded state, temporal validity (request/receipt vs quote-change), current-only snapshots and continuous stock M1 coverage | `test_market_data_primitives.py`, `test_temporal.py`, `test_candles.py`, `test_runtime.py` |
| 2B | Locked Webull SDK 3.1.3, read-only calls, failure classification and bounded workers | `test_sdk.py`, `test_broker.py` |
| 2C | MQTT generation isolation, acknowledgement, HTTP recovery, local book suppression, bounded diagnostics, gaps and backpressure | `test_stream_quality.py`, `test_mqtt.py`, `test_stream_lifecycle.py`, `test_equity_stream.py`, `test_webull_phase2.py` |
| 2D | Paged contract validation, dated AAPL terms, OCC identity, variable increments and position-aware shortlist | `test_discovery.py` |
| 2E | Paced quota windows, service-based admission, active monitoring, cooldown, partial coverage and retries | `test_polling.py`, `test_runtime.py` |
| 2F | Opt-in read-only AAPL isolation and a fixed five-contract pilot with aggregate metrics and session guard | `test_probe.py`, `test_validation.py` |
| 2G | Supervised ingestion and deterministic repeatable snapshots across replacement and controlled reconnect | `test_runtime.py`, `test_validation.py` |

### Phase 2 scoped completion (December 15, 2026)

Independent review [comment 7744231223](https://github.com/heyronith/options/pull/2#issuecomment-7744231223) and owner authorization closed Phase 2 as a **scoped observational ingestion foundation** at `09df7ee` / merged PR #2. Production probes verified login, stock depth, MQTT decoding, contract pagination, option snapshots and trade-bar parsers. Candidate observational policy (2 s freshness, 1 s sync, ≤150 ms clock uncertainty) with quote-change diagnostics and one five-contract AAPL pilot meeting observational targets are recorded in [PROGRESS.md](PROGRESS.md).

**Not certified by Phase 2:** live execution, broad universe, provider-confirmed as-of/cache currency, executable fills, order submission, or resolved data-storage rights.

### Mandatory carry-forward gates (from Phase 2 into later phases)

| Gate | Blocks until |
|---|---|
| Retention / usage / derived-use rights | Any real market-data persistence (local or R2) |
| Historical BBO / as-of chain evidence | Quote-based fill claims or executable historical PnL |
| Provider currency uncertainty acknowledged | Claims of executable market freshness from observational pairs |
| Wider contract metadata / calendar / admission | Expansion beyond dated AAPL monthly scope |
| Sustained multi-session reliability | Production-readiness / continuous monitoring claims |
| Live risk monitoring + disabled live orders | Any live trading path |
| Explicit cloud subscription approval | R2 or other paid cloud enablement |

## Cross-phase validation (owner-approved)

Later phases require **cumulative** offline and, when authorized, production-like integration validation — not offline-only phase gates. Each phase must preserve prior Phase 0–2 acceptance evidence (core event bus/replay, risk defaults, Webull ingestion observational gates), fail closed on regressions, and document any new production-like checks in PROGRESS.md before requesting independent review.

## Phase 3 status

Plan accepted (PR #3). **Synthetic foundation 3A–3D COMPLETE** — merged via [PR #5](https://github.com/heyronith/options/pull/5) at head `646ca2e` (merge `4846b3c`) after independent ACCEPT and owner authorization. **3F-synth COMPLETE** — merged via [PR #8](https://github.com/heyronith/options/pull/8) at independently accepted head `371a30f` (merge `71c0752`). See [PHASE3_PLAN.md](PHASE3_PLAN.md), [docs/PHASE3_DEFERRED.md](docs/PHASE3_DEFERRED.md), and [PROGRESS.md](PROGRESS.md).

**Deferred by owner sequencing amendment (2026-12-15):** 3E (G1 evidence) and 3F-real (G1+G2 + per-session auth) until licensing is resolved. Further G1 investigation is stopped for now. Real market-data persistence remains default-deny. G1 is **not** satisfied. The original Phase 3 real-persistence acceptance bar is **not** closed.

## Workstream A status (2026-12-16)

Independent architectural ACCEPT of the Workstream A plan: [PR #15 comment 7791190343](https://github.com/heyronith/options/pull/15#issuecomment-7791190343) on `72fd5b4`, subject to binding implementation requirements now recorded in [PHASE3E_3F_REAL_PLAN.md](PHASE3E_3F_REAL_PLAN.md). G1 missing fields block activation, not fixture engineering. Collection sessions remain per-session authorized. Local Parquet only. No R2.

## Sequencing amendment (owner-authorized, 2026-12-15)

The owner authorized deferring 3E and 3F-real so Phase 4 may proceed on **synthetic engineering validation**. This is a sequencing change only:

- Work order for remaining Phase 3 real-data gates is paused, not waived.
- Phase 4 integrates Kronos and Chronos candidates per the approved architecture and this plan’s Phase 4 acceptance row. Defaults remain Kronos-mini and Chronos-2 until selection review.
- Real-data accuracy evaluation waits until permitted data exists.
- Real-data persistence and live trading stay disabled.

The 2026-12-16 owner authorization supersedes the pause on 3E / 3F-real. Phase 4–5 synthetic completion remains valid. Prospective permitted data is the intended path. Purchased historical quotes are not.

## Phase 4 status

**Phase 4 synthetic engineering COMPLETE** — independently accepted at [PR #10 comment 7759080889](https://github.com/heyronith/options/pull/10#issuecomment-7759080889) on exact head `0e313a0ca3f67bcd2d233dc69931f8c5ef333c09` and merged (`0c50618`) after owner authorization. Plan ACCEPT remains [PR #9 comment 7756900865](https://github.com/heyronith/options/pull/9#issuecomment-7756900865); amendment ACCEPT remains [PR #11 comment 7757793532](https://github.com/heyronith/options/pull/11#issuecomment-7757793532). Defaults remain Kronos-mini / Chronos-2 and `forecasting.enabled=false`. G1 and real-data accuracy remain deferred. No real-data persistence or live trading. Measured pins, hashes, leakage tests, CPU/MPS numbers, and the 2 s publication benchmark are in [PROGRESS.md](PROGRESS.md) and [PHASE4_PLAN.md](PHASE4_PLAN.md).

## Phase 5 status

Plan independently accepted at [PR #12 comment 7759190378](https://github.com/heyronith/options/pull/12#issuecomment-7759190378) on exact head `acfb4b7185e41903542f248270829b538bf91c28` and merged (`0aef851`) after owner authorization. **Phase 5 synthetic engineering COMPLETE** — independently accepted at [PR #13 comment 7782814596](https://github.com/heyronith/options/pull/13#issuecomment-7782814596) on exact head `9e41c8b0bc58b52f13929f90416dcbfdd86e458c` and merged (`994f021`) after owner approval of CRR, the V1 cash-ex-date eligibility restriction, exclusive single-process writer/catalog ownership, and explicit merge authorization. Defaults remain `pricing.enabled=false`, `risk_free_rate=null`, Kronos-mini / Chronos-2, and `forecasting.enabled=false`. CRR is the accepted American structural engine. QuantLib American 0DTE remains fail-closed reference evidence because the 1.44 wheel has no intraday Date support. Previously accepted queued measurements remain the capacity evidence in [PROGRESS.md](PROGRESS.md); they are not capacity certification. Configured occupancy 8 is not 256-bar admission feasibility. The provisional 256-bar occupancy cap is 2. Accepted forecasting and pricing algorithms are not reopened by remaining-architecture planning. G1 remains an activation gate. No real-data persistence or live trading.

## Phase 6 status

Independent scoped engineering ACCEPT: [PR #20 comment 7794203595](https://github.com/heyronith/options/pull/20#issuecomment-7794203595) on exact head `adb29c4f53437c5e41fb910e7281266d881b19c6`. Owner-authorized merge commit `f98b5f428b13e513b2079fea4c93951b792094e9`. ACCEPT is unpromoted fixture research engineering, not real-quote readiness or empirical evidence. Binding Phase 7/8 carry-forward conditions from that ACCEPT remain in force.

## Phase 7 status

Independent architectural ACCEPT of the Phase 7 plan: [PR #16 comment 7791191382](https://github.com/heyronith/options/pull/16#issuecomment-7791191382) on `b045b35`, subject to binding conditions now recorded in [PHASE7_PLAN.md](PHASE7_PLAN.md). Independent scoped engineering ACCEPT of Phase 7: [PR #21 comment 7796516976](https://github.com/heyronith/options/pull/21#issuecomment-7796516976) on exact head `e95f98a9b7be973316e5327566e5ba03190c27d5`. Owner-authorized merge commit `c3e67ede13b1a91a2ce55b6b8484ba842d60feee`. ACCEPT is unpromoted fixture paper/mock engineering, not real-quote readiness or live routing. Simulated `$100` paper ledger. Live orders remain forbidden. Session-level allocated capital, trade risk, daily loss, optional realized profit target, and start/stop controls cannot weaken the hard 5%/5% caps.

## Phase 8 status

Independent HOLD of the prior Phase 8 plan: [PR #17 comment 7791191930](https://github.com/heyronith/options/pull/17#issuecomment-7791191930). The revised plan is [PHASE8_PLAN.md](PHASE8_PLAN.md). Engineering ACCEPT is fixture end-to-end. Real-quote activation is a later per-session gate. Phase 9 remains a subsequent evidence review.

Independent plan ACCEPT of the dashboard amendment: [PR #22 comment 7794727792](https://github.com/heyronith/options/pull/22#issuecomment-7794727792) on exact head `6566372db32748026dde002b5f8cfa85144d325a`. Owner-authorized merge commit `f86fd440608a1b282fc2f6f5511cef386f7a5988`. Binding dashboard implementation clarifications from that ACCEPT remain in force.

Phase 8 fixture engineering is independently ACCEPTED at exact head `fce61d61c9172cc3eda13696c2cc51cd6913148c` ([PR #23 comment 7812162520](https://github.com/heyronith/options/pull/23#issuecomment-7812162520)). Merge requires explicit owner authorization. Offline real-data activation engineering is submitted separately on `phase-08-real-activation`. The functional runtime reuses accepted fixture-owner mechanisms. Circular activation is removed via a separately authorized metadata-only entitlement probe; market-data preflight is digest-bound and distinct from shortlist discovery. First genuine real-data paper trading remains NO-GO until validated processing/operational permissions, dated scope/inputs/health, independent review, and explicit session authorization are present. Exact next authorization request: `docs/AUTHORIZED_WEBULL_PREFLIGHT.md`. G1 still gates real persistence. Phase 9 remains gated.

## Consolidated plan review

PRs #14–#17 duplicated overlapping documentation and must not be merged independently. The remaining-architecture documentation head is the single review vehicle. Merge requires independent ACCEPT and explicit owner authorization. See [docs/REMAINING_ARCHITECTURE_SEQUENCE.md](docs/REMAINING_ARCHITECTURE_SEQUENCE.md).

## Validation requirements
- Baselines: no-change, simple historical drift, current-IV mathematical repricing; direct Chronos vs structural Kronos/Chronos repricing; Greek feature ablation.
- Data: chronological splits by session, no future covariates unless known at decision time, untouched final test, quote synchronization, documented missingness and historical chain availability.
- Execution: conservative bid/ask and fees, size, fill latency, order rejection and cancellation; stress wider spreads and delays. No assuming a stop guarantees a fill.
- Risk: whole-contract sizing, full premium at risk, settled cash, daily loss cap, open and pending exposure, stale data, duplicate order IDs and unknown order status.
- Performance: measure local inference and p50/p95/p99 pipeline latency, queue backlog and dropped/coalesced data. Do not report proposed latency targets as measured.
- Report negative outcomes. Do not optimize for trading frequency or guaranteed daily return.
