# Implementation plan — gated, evidence-driven

Start with Phase 0; no live trading. Work in order, commit or document checkpoints, and update PROGRESS.md. A passing unit test with synthetic data is not evidence of a predictive edge. Fail closed where a prerequisite is missing.

| Phase | Work | Acceptance criteria |
|---|---|---|
| 0 | Read architecture; inspect repo and environment; audit official Webull docs, SDK and model/library sources, licensing, ARM64 compatibility, permissions, data costs, API limits and available historical fields. | Written compatibility matrix with links, exact versions, verified/unverified distinctions, setup plan and blockers. No real credentials needed. |
| 1 | Scaffold typed configs, schemas, event bus, clock, mock/read-only broker adapter, test fixtures and dependency lock. | Offline tests run; secrets ignored; deterministic event replay; no live submission path enabled. |
| 2 | Build market data ingestion, quote/candle buffers, chain discovery/filtering, rate limit and stale-data handling. | Verified fixtures from documented or actual read-only API; replay matches snapshots; gaps and missing fields detected; synthetic data marked. |
| 3 | SQLite operational journal, Parquet writer and DuckDB queries; establish permitted data collection and historical coverage. | Transaction/restart tests, atomic files, schema migration, reproducible queries, coverage report and data rights review. |
| 4 | Integrate Kronos and Chronos-2; benchmark local inference and compare simple forecasts. | Reproducible versioned outputs, no leakage, correct horizon alignment, CPU/MPS measurements, documented model limitations. |
| 5 | Integrate OpenGreeks and QuantLib; verify numerical accuracy, Greek units, dividends, American exercise and 0DTE time conventions; test joint scenarios. | Reference price tests, finite-difference checks, invalid inputs fail closed, scenario assumptions versioned. No probability claims without calibration. |
| 6 | Implement opportunity scoring and direct/structural forecast comparison; build historical replay and conservative simulated fill model. | Reproducible chronological walk-forward evaluation, cost-aware baselines and ablations, held-out test report. If no edge or no data, report and stop strategy promotion. |
| 7 | Implement capital ledger, position sizing, deterministic risk gates, order lifecycle, position manager and safety supervisor (paper/mock). | Atomic reservations, no overspend, no unsupported positions, no double orders, settlement and race-condition tests, recovery after failures. |
| 8 | Integrate complete paper execution loop, shadow trading with read-only market stream, operational monitoring. | End-to-end paper replay; reliable state reconciliation; no real orders; measured latency and costs; risk and data-quality report. |
| 9 | Independent review and decision on whether the project merits further development. | Document net expectancy and uncertainty, drawdown, realistic fills, model limitations, account constraints and all outstanding blockers. Live activation remains outside V1 and requires separate owner approval. |

## First task

### Phase 2 subphases

- **2C — MQTT ingestion:** normalize verified equity messages; bounded delivery, reconnect and resubscribe, gap tracking, deterministic disconnect/reconnect and failure tests.
- **2D — Contract discovery:** paginated discovery with loop and truncation detection; validate identity and metadata; reject unknown deliverables; test synthetic pages.
- **2E — Polling:** adaptive fair scheduling, centralized endpoint budgets and headroom, timeout and incomplete-batch handling; deterministic rate and failure tests.
- **2F — Read-only connectivity:** explicit opt-in credential handling and read-only entitlement probe, redacted output and safe failure tests; no authenticated development requests.
- **2G — Integration:** deterministic synthetic end-to-end replay, gaps, stale and synchronized quotes, bounded queues and recovery; locked suite and documented acceptance evidence. No real-data or performance claims without separately authorized access.
Read AGENTS.md and ARCHITECTURE.md. Audit Phase 0, then create the minimal Phase 1 scaffold only after reporting the dependency/API findings. Do not install unnecessary packages or commit secrets. Record decisions and actual test results. If current documentation or account permissions cannot be checked, make a clearly labeled mock/read-only integration and specify what must be verified before using real data. No orders may be sent to a live account.

## Validation requirements
- Baselines: no-change, simple historical drift, current-IV mathematical repricing; direct Chronos vs structural Kronos/Chronos repricing; Greek feature ablation.
- Data: chronological splits by session, no future covariates unless known at decision time, untouched final test, quote synchronization, documented missingness and historical chain availability.
- Execution: conservative bid/ask and fees, size, fill latency, order rejection and cancellation; stress wider spreads and delays. No assuming a stop guarantees a fill.
- Risk: whole-contract sizing, full premium at risk, settled cash, daily loss cap, open and pending exposure, stale data, duplicate order IDs and unknown order status.
- Performance: measure local inference and p50/p95/p99 pipeline latency, queue backlog and dropped/coalesced data. Do not report proposed latency targets as measured.
- Report negative outcomes. Do not optimize for trading frequency or guaranteed daily return.
