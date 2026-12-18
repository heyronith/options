# Paper-prep correction map — December 18, 2026

Builds on audit 7820974049 / SHA `60757ca`. **Paper-prep review SHA:** `02dfe281405dca908803589b7ac59da8b698a1bd` (tip `1582e27a67691480e497369eecc7bff808fe1de4`). Author pass for independent review. Not paper GO. Not merge authorization.

| Requirement | Correction | Tests |
|---|---|---|
| 256 historical AAPL M1 OHLCV before open | Session-aware `completed_historical_bars` + `bootstrap_context`; overnight gaps only at verified close→next open; live refresh appends | `tests/test_session_aware_context.py`, `tests/test_candles.py` |
| Replace same-session-only underlying fence | `leakage.py` + `warmup.py` session-aware counts; option series remain same-session live | `tests/test_session_aware_context.py`, `tests/test_audit_7820974049.py` |
| Historical IV / option mid | Investigated: Webull option bars = trade OHLCV only. Retain 32-minute live option warmup; never substitute trade OHLC for mid/IV | documented in `warmup.py`, `candles.py`, `DEC18_VALIDATION_SESSION.md` |
| Paper risk 50%/50%/$50 on $100 | `HARD_RISK_PCT=50`; config/yaml/CI/strategy/costs/policy/engine/tests | `tests/test_config.py`, `tests/test_phase7_oms.py`, hold/phase6/8 risk tests |
| Continuous STARTING→WARMING_UP→READY→preflight→paper | `operator session`; `rebind_authorization`; injected warm models; no RAM discard on success path | `tests/test_continuous_session.py` |
| Dashboard genuine runtime | warmup, source_health, field_presence, resources counters, UI panels | `tests/test_phase8_dashboard.py`, `dashboard/src/snapshot.test.ts` |
| Preserve A–G | No revert of aux IV, M1 grids, freeze bind, atomic sample, per-instrument books, strict preflight | `tests/test_audit_7820974049.py`, `tests/test_m1_option_series.py` |

## Commands

```bash
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
OPTIONSBETA_FORECAST_WEIGHTS=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 \
  uv run --locked --extra storage --extra forecast --extra pricing pytest -q \
  tests/test_forecast_benchmark_local.py tests/test_forecast_integration.py \
  tests/test_forecast_replay.py tests/test_forecast_weights_local.py \
  tests/test_pricing_integration.py tests/test_phase8_loop.py \
  tests/test_phase8_real_runtime.py -k 'weight or local or integration or benchmark'
uv run --locked python scripts/scan.py
cd dashboard && npm test && npm run build
```

## Remaining blockers (honest)

1. Independent review ACCEPT of the exact tip SHA.
2. Owner dated Webull authorizations (preflight session, then paper_session) — not issued by this pass.
3. Pre-open Webull prior-session RTH bar return shape unverified live.
4. Clean git tree required at paper handoff inside `operator session`.
5. No authenticate / merge / live orders without separate explicit authorization.
