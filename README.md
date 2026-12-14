# Options research scaffold

Python 3.12, offline-first and non-agentic. The current phase provides validated configuration, typed market/event schemas, deterministic replay primitives, bounded event delivery, and mock/read-only market-data boundaries.

## Setup

```bash
uv sync --extra dev --locked
uv run --locked pytest
uv run --locked python -c 'from optionsbeta.config import load_config; print(load_config("config/system.yaml").system.mode.value)'
```

Use CPython 3.12.13 from `.python-version`; `uv` will select or install that interpreter. The system `python3` may point at a different version.

`config/system.yaml` defaults to offline replay and a mock broker. The mock quote fixture is synthetic and is not an observed market record. The Webull adapter is a read-only transport boundary tested with a fake client; no authentication, account access, network call, order method, fill, forecast or strategy is implemented.

Replay processes one event at a time: consumers must acknowledge an event only after its handler finishes, and replay will not advance its shared clock until all subscribers acknowledge. Webull snapshot batches that omit requested symbols raise `IncompleteSnapshotBatchError`; the adapter never fills gaps from cached quotes.

The Phase 0 API and dependency findings, unresolved assumptions, and documented Webull option-data limitations are in [PHASE0_AUDIT.md](PHASE0_AUDIT.md). In particular, the reviewed Webull market stream does not document options, and its option history does not include historical bid/ask quotes.

## Development and review

GitHub at [heyronith/options](https://github.com/heyronith/options) is the source of truth. Work on a phase-specific branch and open a pull request to `main`. Wait for independent technical review before merging or starting the next phase. Never merge without explicit owner authorization. Follow [AGENTS.md](AGENTS.md), keep [PROGRESS.md](PROGRESS.md) current, and audit changes for secrets and restricted data before committing.

GitHub Actions runs the locked test suite, lock validation and offline safety checks on phase branch pushes and pull requests to `main`.
