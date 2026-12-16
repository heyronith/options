# Phase 4 plan — Kronos and Chronos-2 synthetic forecasting

**Status:** plan accepted. Implementation is on `phase-04-forecast-impl` and is submitted separately for independent acceptance. This document remains the accepted plan plus the binding review clarifications below.  
**Plan ACCEPT:** independent review [comment 7756900865](https://github.com/heyronith/options/pull/9#issuecomment-7756900865) at `dc1d07a8962a098471c2b8714f2d21fc9d275af1`. Owner authorized merge of PR #9 at that commit (merge `6ed881d10edc202d163d70bb39a8373cec5036c0`) and 4A–4G implementation.  
**Base:** merged `main` after 3F-synthetic acceptance (`71c0752` / [PR #8](https://github.com/heyronith/options/pull/8); independently accepted head `371a30f` / `371a30fa599fac2d71db8f5d76eaf6a0e47f2c9e`).  
**Owner sequencing amendment (2026-12-15):** defer **3E** and **3F-real** until licensing is resolved; stop further G1 investigation for now; proceed with Phase 4 on synthetic data. Real-data accuracy evaluation is deferred until permitted data exists. This sequencing amendment does **not** waive G1, enable real persistence, or authorize live trading.

The accepted plan still does **not** authorize real market-data persistence, authenticated Webull collection, orders, live trading, G1 research, Chronos-3, hidden downloads, or Phase 5. Implementation required explicit owner authorization after plan ACCEPT; that authorization was given for 4A–4G on synthetic data only.

Read-only public-source check for this plan: **2026-12-15**. Versions below are planning candidates, not a completed local install or benchmark.

---

## 1. Objectives

Phase 4 acceptance in [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md):

> Integrate Kronos and Chronos-2; benchmark local inference and compare simple forecasts.  
> Reproducible versioned outputs, no leakage, correct horizon alignment, CPU/MPS measurements, documented model limitations.

Concrete objectives:

1. Integrate **Kronos-mini** (underlying complete M1 candles) and **Chronos-2** (IV and direct premium paths) as **off-hot-path** workers.
2. Keep the existing architecture: `MarketRuntime` / decision snapshots remain the as-of source; EventBus critical fanout stays free of model work; storage stays isolated.
3. Engineering-validate on **trusted synthetic** fixtures only. Forecasts are hypotheses, not signals.
4. Compare model outputs to simple baselines (no-change, historical drift). Do **not** claim predictive edge, calibration, or executable option value.
5. Preserve cumulative Phase 0–3 offline suites, safety defaults, and resource caps on Mac M4 / 24 GB.
6. Document measured CPU/MPS latency, memory, and failure modes. Do not report proposed latency targets as measured.

---

## 2. Non-goals

- Real-data accuracy, walk-forward PnL, fill simulation, or opportunity scoring (Phases 5–6).
- OpenGreeks / QuantLib pricing (Phase 5). No structural reprice of Kronos/Chronos outputs in Phase 4.
- Joint calibrated spot/IV probabilities. Insufficient permitted history; any later joint view is Phase 5+ and must stay labeled sensitivity-only until dependence is estimated.
- Chronos-3, SageMaker, AutoGluon-Cloud, paid inference, agents, NautilusTrader, CatBoost, LightGBM.
- Fine-tuning or training.
- Enabling `storage.enabled`, `allow_real_market_persistence`, `r2.enabled`, order submission, or live trading.
- Further G1 licensing investigation, Webull contact, or authenticated sessions.
- 3E / 3F-real persistence work.
- Seconds-level forecasts from minute bars. Horizons stay integer multiples of `candle_interval_seconds` (already enforced in config).

---

## 3. Sequencing and carry-forward gates

| Item | Status after owner amendment |
|---|---|
| 3A–3D synthetic foundation | Complete (PR #5) |
| 3F-synth G2 R2 | Complete (PR #8, merge `71c0752`) |
| **3E / G1** | **Deferred** until licensing is resolved. Investigation **stopped**. Real persistence remains default-deny. |
| **3F-real** | **Deferred** (needs G1 + session auth). |
| Phase 4 | Plan accepted (PR #9). Implementation 4A–4G proceeds on synthetic engineering data only. |

Carry-forward gates that still bind Phase 4:

| Gate | Effect on Phase 4 |
|---|---|
| G1 unresolved | No real quote/candle/IV persistence; no real-data model evaluation |
| G3 historical BBO / as-of | No fill or executable-premium claims |
| G4 provider currency | Observational snapshots are not executable freshness |
| Defaults off | `offline_replay`, mock broker, storage/R2/orders/live remain disabled |

Synthetic storage/replay from Phase 3 may feed **offline** forecast jobs when those paths are already accepted. Phase 4 must not turn storage or R2 on by default. The original Phase 3 real-persistence acceptance bar (3E + 3F-real + rights review) stays deferred; Phase 4 does not claim that bar.

---

## 4. Architecture fit

```text
MarketRuntime.measure() / complete candles
        │  immutable as-of snapshot (cutoff_ns, generations)
        ▼
ForecastTap.try_enqueue()          # owner loop; never awaits inference
                                   # follow AnalyticsTap isolation: not an EventBus subscriber
        │
        ▼
Bounded forecast queue             # drop/coalesce obsolete work with gap ids
        │
        ▼
Forecast worker (CPU or MPS)       # never on EventBus critical fanout
        │
        ├─ Kronos-mini: underlying OHLCV(/amount) paths
        ├─ Chronos-2: IV path and direct premium path (separate Forecast records)
        └─ Baselines: no-change, historical drift
        │
        ▼
Forecast registry (in-memory + optional local synthetic artifact)
        │
        ▼
Later phases only: pricing / opportunity / risk   # not Phase 4
```

Rules:

- Inference is a **model worker**, not an EventBus subscriber on the risk/replay barrier.
- Every `Forecast` records `input_cutoff_timestamp_ns`, model name/version/revision, horizon, quantiles, `generated_timestamp_ns`, `valid_until_ns`, and measured `inference_latency_ms`.
- Inputs may use only observations with `available_ns <= cutoff_ns` (no leakage). Incomplete candles are excluded.
- Stale, gapped, or insufficient context fails closed: no forecast, explicit reason. No silent model substitution.
- Chronos-2 **direct premium** is a comparison path, not averaged with a structural reprice (structural reprice is Phase 5).
- Missing IV / volume / amount stay missing. Do not invent covariates.
- Known-future covariates: only calendar/session fields known at decision time. No future quotes, IV, or Greeks.

Proposed modules (implementation PR, after plan ACCEPT):

| Module | Role |
|---|---|
| `intelligence/forecast_types.py` | Versioned Forecast / input schemas |
| `intelligence/kronos_engine.py` | Kronos-mini adapter around pinned upstream API |
| `intelligence/chronos_engine.py` | Chronos-2 adapter around `Chronos2Pipeline` |
| `intelligence/baselines.py` | No-change and drift |
| `intelligence/forecast_tap.py` | Owner-loop nonblocking enqueue, modeled on `AnalyticsTap`; never awaits inference |
| `intelligence/forecast_worker.py` | Bounded queue, device selection, fail-closed load |
| `intelligence/forecast_registry.py` | Idempotent forecast identity and expiry |
| `intelligence/leakage.py` | Cutoff / availability checks |

Architecture already names `intelligence/` in [ARCHITECTURE.md](ARCHITECTURE.md). This plan does not add a new runtime process model.

Out of Phase 4 even though architecture lists them under `intelligence/`: `scenario_generator.py` and `forecast_calibration.py`. Joint scenarios and calibration need permitted history and are later-phase work. Phase 4 may leave those modules unimplemented.

---

## 5. Public-source discovery (planning only)

Verified from public pages on 2026-12-15. Local import, weight hash, and MPS behavior remain **unverified** until the implementation PR.

| Component | Observed public fact | Phase 4 planning choice |
|---|---|---|
| Kronos source | [shiyu-coder/Kronos](https://github.com/shiyu-coder/Kronos) `master` tip `67b630e67f6a18c9e9be918d9b4337c960db1e9a` (2026-04-13). MIT. No PyPI package. | Pin this commit (or a later reviewed SHA). Vendor only the inference subset after license scan. |
| Kronos API | `KronosPredictor.predict(df, x_timestamp, y_timestamp, pred_len, T, top_p, sample_count)` and `predict_batch`. Required columns `open,high,low,close`; `volume`/`amount` optional. | Map complete synthetic M1 candles. If `amount` is absent, use the documented no-amount path; do not invent amount. |
| Kronos-mini | [NeoQuasar/Kronos-mini](https://huggingface.co/NeoQuasar/Kronos-mini) 4.1M params, context 2048, tokenizer [NeoQuasar/Kronos-Tokenizer-2k](https://huggingface.co/NeoQuasar/Kronos-Tokenizer-2k), MIT. | Default model. `context_bars=256` is inside 2048. Pin the observed HF revisions below; reconfirm file hashes after download. |
| Kronos deps (upstream `requirements.txt`) | `torch>=2.0.0`, `einops==0.8.1`, `huggingface_hub==0.33.1`, `pandas==2.2.2`, plus numpy/matplotlib/tqdm/safetensors. | Resolve against Chronos constraints in one lock. Do not install matplotlib into the hot path. |
| Chronos package | [chronos-forecasting 3.0.0](https://pypi.org/project/chronos-forecasting/) (2026-12-04; git tag `v3.0.0` commit `e92ce1f306e69c4a2f734057178dc33b7d11e218`). Apache-2.0 classifiers/LICENSE. Declares Python `>=3.10`, `torch>=2.7,<3`, `transformers>=5,<6`, `accelerate>=1.3,<2`, `numpy>=2,<3`, `pandas>=2.2.2,<4`, `einops<1,>=0.7.0`. | Candidate pin `3.0.0` **only** to load Chronos-2. Phase 0 recorded 2.3.0; last 2.x is 2.3.2. 4A may pin 3.0.0 if Chronos-2 import succeeds, or pin the latest 2.3.x if 3.0.0 is incompatible. Do not load Chronos-3. |
| Chronos-2 API in 3.0.0 | Package `__init__.py` still exports `Chronos2Pipeline`. `src/chronos/chronos2/pipeline.py` still defines `from_pretrained`, `predict`, and `predict_df`. Public README now demos Chronos-3; Chronos-2 model card still shows `Chronos2Pipeline.predict_df`. | Adapter uses `Chronos2Pipeline.from_pretrained("amazon/chronos-2")` and `predict_df`. Explicit local `revision=` pin. No `chronos-forecasting[text]` extra (LLM/Bedrock path). |
| Chronos-2 weights | [amazon/chronos-2](https://huggingface.co/amazon/chronos-2) HF SHA `29ec3766d36d6f73f0696f85560a422f50e8498c` (lastModified 2026-06-05). Apache-2.0. 119,477,664 F32 params. Context 8192, max prediction 1024. CPU and GPU documented; **MPS not claimed**. | Keep Chronos-2 as the approved V1 model (`config.forecasting.chronos_model`). Measure CPU; try MPS only as an experiment with fail-closed fallback to CPU. |
| Chronos-3 | 3.0.0 README recommends Chronos-3 and optional text steering via an LLM translator. | **Out of scope.** Switching models or adding a runtime LLM path is an architecture change requiring owner approval. Do not silently replace Chronos-2. |
| PyTorch | [torch 2.15.0](https://pypi.org/project/torch/) current on PyPI (uploaded 2026-10-28); `requires-python >=3.11`. Phase 0 noted MPS on this Apple Silicon host is plausible, not benchmarked. | Pin a torch that satisfies Chronos `>=2.7,<3` and local ARM64 wheels. Record exact version after the first successful lock. |
| Current project lock | `uv.lock` has **no** `numpy`, `pandas`, `torch`, `transformers`, or `huggingface-hub`. Storage extra is `pyarrow`/`duckdb`/`boto3` only. | Adding a `forecast` extra is a large lock expansion. Default CI stays `--extra storage` unless review later accepts adding forecast to CI. |

Observed HF revisions to pin at implementation (reconfirm file hashes after download):

| Artifact | Revision |
|---|---|
| Kronos GitHub `master` | `67b630e67f6a18c9e9be918d9b4337c960db1e9a` |
| `NeoQuasar/Kronos-mini` | `f4e68697d9d5aed55cef5c96aabc3376bcad9f81` |
| `NeoQuasar/Kronos-Tokenizer-2k` | `26966d0035065a0cae0ebad7af8ece35bc1fb51c` |
| chronos-forecasting git tag `v3.0.0` | `e92ce1f306e69c4a2f734057178dc33b7d11e218` |
| `amazon/chronos-2` | `29ec3766d36d6f73f0696f85560a422f50e8498c` |

Unresolved until implementation:

- Combined lock feasibility (Kronos `pandas==2.2.2` and `huggingface_hub==0.33.1` vs Chronos `pandas>=2.2.2,<4` and `transformers>=5,<6`).
- Whether `chronos-forecasting==3.0.0` imports and runs Chronos-2 on this Mac without selecting a Chronos-3 checkpoint.
- File SHA-256 hashes after local weight download.
- MPS operator coverage for both models on this Mac.

If the combined lock cannot satisfy both upstream stacks without an architecture change, stop and document the blocker rather than substituting Chronos-3 or dropping a required model.

---

## 6. Data, leakage, and horizons

**Inputs (synthetic only):**

- Complete underlying M1 candles from trusted synthetic producers / accepted replay fixtures. `Candle.amount` is optional in project schemas; if absent, use Kronos’s documented no-amount path and do not invent amount.
- Synthetic option premium and IV series **only when the fixture actually contains those fields**. Phase 2 views still leave IV/Greeks unavailable on real observational snapshots; Phase 4 must not backfill them.
- Decision cutoff from `MarketRuntime.measure()` or reconstructed frames. Forecast `input_cutoff_timestamp_ns` equals that cutoff.

**Leakage tests:**

- Any input row with `available_ns > cutoff_ns` is rejected.
- Future timestamps in `y_timestamp` / Chronos future frame may include only known-in-advance calendar fields.
- Replaying the same synthetic cutoff twice yields the same forecast identity; changing a post-cutoff bar must not change the earlier forecast.

**Horizon alignment:**

- Configured horizons `[60, 180, 300, 600, 900]` seconds, candle interval 60.
- `prediction_length_bars = horizon_seconds / 60`. Reject non-aligned horizons (already a config invariant).
- Do not interpolate minute forecasts to seconds.

**Outputs:**

- One `Forecast` per `(model, instrument, target, cutoff, horizon, revision)`.
- Quantiles recorded as produced; no calibration_version until real permitted history exists.
- Baseline forecasts stored beside model forecasts for the same cutoff.

---

## 7. Subphases (implementation, after plan ACCEPT)

| ID | Work | Exit evidence |
|---|---|---|
| **4A** | Compatibility matrix: pin Kronos SHA, Chronos package (3.0.0 or latest 2.3.x that loads Chronos-2), torch/transformers, HF revisions; license scan; `forecast` extra; `forecasting.enabled=false` default | Lock diff, import checks, licenses recorded. CI default extra stays storage-only unless review accepts otherwise. CI safety script later asserts forecasting remains disabled. |
| **4B** | Schemas, leakage fence, horizon mapper, baselines | Unit tests: cutoff rejection, incomplete-candle exclusion, aligned horizons, deterministic baseline outputs |
| **4C** | Kronos-mini adapter, synthetic M1 fixtures, fail-closed missing context | Offline synthetic predict; versioned Forecast; no real candles |
| **4D** | Chronos-2 IV and direct-premium adapters; missing IV fail-closed | Separate forecast records; no averaging with structural price |
| **4E** | Worker/queue isolation from MarketRuntime owner loop; expiry; no EventBus critical subscriber | Loop-latency regression vs Phase 3 tap tests; drop/gap accounting |
| **4F** | CPU vs MPS measurement harness; document limitations | Actual p50/p95/p99, RSS, device used; no invented numbers |
| **4G** | Cumulative integration: synthetic runtime → frames/candles → forecasts; prior suites green | Full offline pytest; scan; defaults still safe |

Weights download is an explicit implementation step after 4A pin, into gitignored `models/`. Default CI must not require network weight fetch; tests that need weights are locally gated (same pattern as `OPTIONSBETA_R2_LIVE`). CI still runs schema, leakage, baseline, and fake-engine isolation tests.

---

## 8. Resource and safety constraints

Host: macOS Apple Silicon M4, 24 GB RAM.

- One forecast worker; bounded queue; no unbounded context growth (`context_bars` cap, Kronos-mini max 2048).
- Prefer Kronos-mini (4.1M) over Kronos-small/base for V1 local inference unless measurement shows mini cannot run. Do not load Chronos-2 and Kronos concurrently without a measured memory budget.
- `inference_device=auto` may select MPS only after a successful device probe; otherwise CPU. CUDA paths in upstream READMEs are not used.
- Keep the 1 GB free-space reserve. Model cache under `models/` counts against local disk; refuse load if reserve would be breached.
- Fail closed on load error, NaN/Inf outputs, horizon mismatch, or device OOM: emit no forecast.
- Secrets, HF tokens if any, and weight files stay untracked. No credentials in logs.
- Risk limits unchanged: $100 research equity, 5% caps, long options only, no overnight, no live orders.

---

## 9. Validation (when implementation is authorized)

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage pytest -q
# plus forecast extra tests once 4A lands
uv run --locked python scripts/scan.py
# defaults: offline_replay, mock broker, storage/r2 disabled,
# forecasting.enabled=false (to be added), orders/live off
```

Current committed defaults remain: `system.mode=offline_replay`, `broker.provider=mock`, `storage.enabled=false`, `allow_real_market_persistence=false`, `storage.r2.enabled=false`, `order_submission_enabled=false`, `live_trading_enabled=false`. `ForecastingConfig` has no `enabled` flag today; implementation adds `forecasting.enabled=false` and CI asserts it.

Required reports in PROGRESS.md:

- Exact pins, HF revisions, licenses
- Synthetic fixture description (must say synthetic)
- Leakage and horizon tests
- Measured CPU/MPS times and memory (or explicit “MPS unavailable”)
- Limitations: no real-data accuracy, no edge, no calibration
- Cumulative Phase 0–3 suite result

Independent review is required before merge. Implementation author review does not count.

### Binding independent-review clarifications (comment 7756900865)

These bind 4A–4G:

1. Kronos `predict` returns a sample-averaged DataFrame, not quantiles or a median. Missing volume auto-zeros and missing amount is derived as `volume * mean(OHLC)` upstream. Preserve missingness. Adapter-only preprocessing must be labeled and explicitly approved; never present a proxy as observed amount. Reject unsupported missing inputs. Do not mislabel point forecasts as median or quantiles. Either leave distribution fields nullable or obtain actual sample paths via a pinned adapter and document uncalibrated empirical quantiles. Record sampling params/seed, input digest, model/tokenizer hashes, and device.
2. Last eligible complete bar end and decision cutoff stay distinct. Target timestamps are relative to the last complete bar and the cutoff; do not label the next bar as cutoff+60s when the input is stale or misaligned. Reject gaps, session/expiry crossings, and leaky future covariates. IV is an annualized decimal. Premium is observed mid, not an executable price, and requires contract identity. Never reconstruct unavailable real IV.
3. Freeze as-of input including candle revisions/availability and run/domain/generation. Fence stale in-flight work and registry publication on reconnect, clock fault, and expiry using paired clocks. Bound queue bytes/context and timeouts. Do not block the owner loop or critical bus.
4. Exact dependency feasibility, licenses, weight hashes, and offline-only load after explicit download. Use a forecast-enabled cumulative test lane and actual local-weight inference on both models. Fake engines are insufficient. Measure warm/cold inference, p50/p95/p99 including queue wait and owner-loop overhead, RSS, disk, and actual CPU/MPS with bounded batch/sample settings on M4. Synthetic replay must produce actual outputs for all five horizons and baselines. Tests: post-cutoff changes do not alter input/identity; seeded output stays within a declared tolerance. No predictive-accuracy claims. No hidden download, Chronos-3, G1 research, or Phase 5.

Implementation choices recorded in [PROGRESS.md](PROGRESS.md): vendored Kronos sample paths (`return_samples=True`); missing amount rejected unless `allow_amount_proxy=true`; volume remains required by the candle schema rather than auto-zeroed; Chronos-2 `predictions` treated as the 0.5 quantile.

---

## 10. Stop conditions

Stop and return to the owner if:

- Combined dependency lock is infeasible without dropping Kronos or Chronos-2
- Chronos-2 cannot be loaded from the pinned package without substituting Chronos-3 or installing the Chronos text/LLM extra
- Local inference exceeds memory/disk reserves even for Kronos-mini + Chronos-2 sequentially
- Any path would persist real market data or enable live trading

No Phase 5 work in the Phase 4 implementation PR.
