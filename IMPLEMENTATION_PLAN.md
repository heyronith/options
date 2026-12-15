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

Production probes verified login, stock depth, MQTT decoding, contract pagination, option snapshots and the corrected trade-bar parsers. Owner-authorized evidence established a candidate observational decision policy (2 s freshness, 1 s sync, ≤150 ms clock uncertainty) with quote-change age/skew retained as diagnostics. One owner-authorized regular-session five-contract pilot under those gates is recorded in [PROGRESS.md](PROGRESS.md). Phase 2 remains on hold for independent review of that pilot evidence and resolution of usage rights. The December 18 AAPL scope requires renewed product and calendar checks before broader use. Do not expand until reliability passes and the owner authorizes expansion. Do not treat HTTP success or observational coverage as provider-confirmed executable currency. Keep quote-based fill evaluation blocked without point-in-time chain and bid/ask data. Independent technical review and explicit owner merge permission are mandatory. Keep PR #2 open until then. Phase 3 has not started; no R2/DuckDB subscription or implementation yet.

## Cross-phase validation (owner-approved)

Later phases require **cumulative** offline and, when authorized, production-like integration validation — not offline-only phase gates. Each phase must preserve prior acceptance evidence, fail closed on regressions, and document any new production-like checks in PROGRESS.md before requesting independent review.

## Validation requirements
- Baselines: no-change, simple historical drift, current-IV mathematical repricing; direct Chronos vs structural Kronos/Chronos repricing; Greek feature ablation.
- Data: chronological splits by session, no future covariates unless known at decision time, untouched final test, quote synchronization, documented missingness and historical chain availability.
- Execution: conservative bid/ask and fees, size, fill latency, order rejection and cancellation; stress wider spreads and delays. No assuming a stop guarantees a fill.
- Risk: whole-contract sizing, full premium at risk, settled cash, daily loss cap, open and pending exposure, stale data, duplicate order IDs and unknown order status.
- Performance: measure local inference and p50/p95/p99 pipeline latency, queue backlog and dropped/coalesced data. Do not report proposed latency targets as measured.
- Report negative outcomes. Do not optimize for trading frequency or guaranteed daily return.
