# Options research scaffold

Python 3.12, offline-first and non-agentic. Phases 0–2 provide validated configuration, typed market/event schemas, deterministic replay primitives, bounded event delivery, and a scoped Webull observational market-data ingestion foundation (not live trading or fill certification). Phase 3 adds an optional synthetic storage foundation (`uv sync --extra storage`) with a default-deny rights fence; 3F-synth added a G2 synthetic R2 path that stays disabled by default. Real market-data persistence remains disabled. 3E and 3F-real are deferred until licensing is resolved. Phase 4 adds optional synthetic forecasting (`uv sync --extra forecast`) with `forecasting.enabled=false` by default. Candidate adapters can load pinned Kronos-mini/small/base and Chronos-2 / Chronos-3 Small/Base/Large weights after an explicit authorized download; committed defaults remain Kronos-mini and Chronos-2. After the operational 2 s publication benchmark, unused local candidate weights were removed; pins and checksums remain. Weights stay in gitignored `models/`. Chronos-3 text steering is not used. Phase 4 synthetic engineering is complete and merged. Phase 5 adds optional synthetic OpenGreeks/QuantLib/CRR pricing (`uv sync --extra pricing`) with `pricing.enabled=false` and `risk_free_rate=null` by default. Structural American marks use remaining-calendar CRR exact time. QuantLib American 0DTE remains fail-closed reference evidence on the installed 1.44 wheel because intraday Dates are unsupported. Theoretical marks are not executable bid/ask. G1 remains deferred. Default remains offline/mock; order submission stays disabled.

## Setup

```bash
uv sync --extra dev --extra storage --extra forecast --extra pricing --extra dashboard --locked
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest
uv run --locked python -c 'from optionsbeta.config import load_config; print(load_config("config/system.yaml").system.mode.value)'
```

Use CPython 3.12.13 from `.python-version`; `uv` will select or install that interpreter. The system `python3` may point at a different version.

`config/system.yaml` defaults to offline replay and a mock broker. The mock quote fixture is synthetic and is not an observed market record. Phase 2 includes Webull HTTP and MQTT ingestion. The offline suite uses synthetic inputs and fake clients. There is no order submission interface.

Replay processes one event at a time: consumers must acknowledge an event only after its handler finishes, and replay will not advance its shared clock until all subscribers acknowledge. Webull snapshot batches that omit requested symbols raise `IncompleteSnapshotBatchError`; the adapter never fills gaps from cached quotes.

The Phase 0 API and dependency findings, unresolved assumptions, and documented Webull option-data limitations are in [PHASE0_AUDIT.md](PHASE0_AUDIT.md). In particular, the reviewed Webull market stream does not document options, and its option history does not include historical bid/ask quotes.

## Market data

Run `uv run --locked pytest -q tests/test_runtime.py` for repeatable offline startup, discovery, quote ingestion, gap recovery, as-of reads and shutdown. The final integration case uses Webull request objects and its protobuf decoder with simulated providers. See [the architecture](ARCHITECTURE.md) for the input and readiness contracts.

The standalone `uv run --locked python -m optionsbeta.market_data.probe` command is disabled by default. For an explicitly authorized read-only validation, choose `--authorize-read sandbox` or `--authorize-read production`, supply `--stock` and the matching `--category US_STOCK` or `--category US_ETF`. Use `--local-env` for the private, owner-only project `.env` (mode 0600, one NAME=value per line using the names in `.env.example`). Otherwise it uses the process environment. Never put credentials in command arguments. An application requiring two-factor authentication stops before login unless you also pass `--verify-in-app`. That flag permits one Webull authentication challenge followed by status checks at five-second intervals. Approve only the matching Webull prompt. The session token stays in memory for the probe and is never printed or written to disk. Avoid repeated challenges.

Allow for the 60-second startup quota window. By default the probe selects an observed listed call for availability checks only. An optional `--option` accepts an explicit OCC symbol. `--samples` accepts 1–10 sequential samples. Output contains aggregate diagnostics, no raw books, IDs, secrets or bar values. Access results cannot establish storage or redistribution rights. Do not collect or persist real market data until usage/retention terms are confirmed (mandatory Phase 3 precondition). Unresolved production-readiness gates are listed in [PROGRESS.md](PROGRESS.md) and [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md).

## Development and review

GitHub at [heyronith/options](https://github.com/heyronith/options) is the source of truth. Work on a phase-specific branch and open a pull request to `main`. Wait for independent technical review before merging or starting the next phase. Never merge without explicit owner authorization. Follow [AGENTS.md](AGENTS.md), keep [PROGRESS.md](PROGRESS.md) current, and audit changes for secrets and restricted data before committing.

The local operator dashboard is a FastAPI read/command surface plus a React/TypeScript static bundle. Committed defaults keep `dashboard.enabled=false`, loopback bind, paper/live submission off, and collection off. Start it only on localhost after setting `OPTIONSBETA_DASHBOARD_TOKEN` in the private environment:

```bash
cd dashboard && npm ci && npm run build
uv run --locked --extra dashboard python -m optionsbeta.dashboard
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator readiness
```

The default dashboard command remains fixture/offline. Real-source operator modes are documented in [docs/REAL_DATA_OPERATOR.md](docs/REAL_DATA_OPERATOR.md). The functional real-data runtime is implemented for offline gated validation. First genuine paper trading remains NO-GO until permitted processing/recovery, dated scope/inputs/health, independent review, and explicit session authorization.

GitHub Actions runs the locked test suite, lock validation, offline safety checks, and the local dashboard build on phase branch pushes and pull requests to `main`.
