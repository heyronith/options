# Phase 4 plan — quality-first forecasting amendment

**Status:** 4H–4J feasibility evidence accepted. Operational 4K selection against the existing 2 s publication gate is submitted on `phase-04-forecast-impl` for final Phase 4 acceptance review. Defaults remain Kronos-mini / Chronos-2 and `forecasting.enabled=false`.  
**Amendment ACCEPT:** independent review [comment 7757793532](https://github.com/heyronith/options/pull/11#issuecomment-7757793532) at `86ad46b`. Owner authorized merge of PR #11 (merge `08ca119`) and the expanded download/benchmark under the approved resource constraints.  
**Prior plan ACCEPT:** [PR #9 comment 7756900865](https://github.com/heyronith/options/pull/9#issuecomment-7756900865) at `dc1d07a8962a098471c2b8714f2d21fc9d275af1`; merge `6ed881d10edc202d163d70bb39a8373cec5036c0`.  
**Current implementation:** [PR #10](https://github.com/heyronith/options/pull/10) on `phase-04-forecast-impl`. Remaining HOLD at `5f680ce` ([comment 7757793005](https://github.com/heyronith/options/pull/10#issuecomment-7757793005)) was addressed before expanded adapters. PR #10 is **not** merged.  
**Owner amendment (2026-12-15):** prioritize forecasting quality over unnecessarily minimizing resource consumption. Benchmark Kronos-mini/small/base and Chronos-2 plus Chronos-3 Small/Base/Large on CPU and MPS.  
**G1 remains deferred.** No real-data persistence, live trading, or Phase 5.

This implementation does not authorize Chronos-3 text/LLM steering, paid inference, real persistence, orders, live trading, default-model changes, or Phase 5.

Read-only public-source check for this amendment: **2026-12-15**. No expanded candidate weights were downloaded for this plan.

---

## 1. Why amend

The accepted Phase 4 plan integrated Kronos-mini and Chronos-2 and treated larger models as out of V1 unless measurement showed mini could not run. The owner has now authorized a quality-first amendment: keep the non-agentic architecture, but stop treating the smallest feasible model as the default quality choice.

The amendment still requires:

- local, non-agentic, event-driven forecasting
- official Webull provider unchanged
- synthetic engineering validation only
- sequential model load
- no runtime LLM, agent, paid inference, or Chronos-3 text steering
- fail-closed leakage, horizon, provenance, and worker fences from the accepted plan and PR #10 HOLD

The original Phase 4 acceptance bar remains: reproducible versioned outputs, no leakage, correct horizon alignment, CPU/MPS measurements, documented limitations. This amendment adds a candidate comparison and a provisional selection rule. It does **not** add real-data accuracy, calibration, or edge claims. G1 is still unresolved, so selection cannot use permitted historical option/IV series.

---

## 2. Non-goals that still bind

- Real-data accuracy, walk-forward PnL, fills, or opportunity scoring.
- OpenGreeks / QuantLib, joint calibrated scenarios, or structural reprice.
- Chronos-3 text steering, `chronos-forecasting[text]`, Bedrock, Qwen embedding download, paid inference, agents, NautilusTrader, CatBoost, LightGBM.
- Fine-tuning or training.
- Enabling storage, real persistence, R2, orders, or live trading.
- Further G1 investigation or authenticated Webull collection.
- Kronos-large: official cards still mark it unpublished.
- Chronos-3 tiny/mini: owner candidate list is Small/Base/Large plus Chronos-2.
- Seconds-level forecasts from minute bars.
- Changing risk limits or forcing trades.

Proposed architecture delta, not implemented here: allow the Phase 4 worker to evaluate additional pinned Kronos and Chronos-3 candidates while keeping the same tap/worker/registry isolation. Architecture text updates wait for amendment ACCEPT.

---

## 3. Carry-forward gates

| Gate | Effect |
|---|---|
| G1 unresolved | No real quote/candle/IV persistence; no real-data model evaluation |
| G3 / G4 | No executable-premium or provider-confirmed freshness claims |
| Defaults off | `offline_replay`, mock broker, storage/R2/orders/live, `forecasting.enabled=false` |
| PR #10 | HOLD corrections are a separate implementation review; this amendment does not merge PR #10 |

PR #10 HOLD items remain binding on the current Kronos-mini/Chronos-2 implementation: exact elapsed/target semantics, synthetic provenance, owner-published health fence, full forecast identity, and Phase 3 reconstructed replay. Expanded models, if later accepted, must reuse those fences.

---

## 4. Architecture fit

Unchanged isolation:

```text
MarketRuntime.measure() / reconstructed Phase 3 frames
        │
ForecastTap (owner loop; nonblocking)
        │
Bounded forecast queue
        │
Forecast worker — one model loaded at a time
        ├─ Kronos candidate: underlying M1 path
        ├─ Chronos candidate: IV path and observed-mid path
        └─ Baselines: no-change, drift
        │
Forecast registry
```

Rules that do not change:

- Inference stays off the owner loop and EventBus critical fanout.
- Inputs use only observations with `available_ns <= cutoff_ns`.
- Missing IV/amount stay missing unless the already-reviewed labeled amount proxy is explicitly enabled.
- Known-future covariates remain calendar/session only.
- Chronos point forecasts remain the library 0.5 quantile; Kronos point forecasts remain a sample mean. Neither is a median unless the adapter actually computes one.
- Direct premium remains `observed_mid_not_executable`.

Sequential load is mandatory for the expanded benchmark: load one candidate, measure, unload, `gc`, clear MPS cache if present, then the next candidate. Do not keep Kronos and Chronos resident together.

---

## 5. Public-source verification (2026-12-15)

### 5.1 Kronos

Official sources: [shiyu-coder/Kronos](https://github.com/shiyu-coder/Kronos) README at `67b630e67f6a18c9e9be918d9b4337c960db1e9a`; Hugging Face cards; paper [arXiv 2508.02739](https://arxiv.org/abs/2508.02739). Source and cards are MIT.

| Model | Tokenizer | Context | Params | HF revision observed | `model.safetensors` HEAD bytes | License |
|---|---|---|---|---|---|---|
| Kronos-mini | Tokenizer-2k | 2048 | 4.1M | `f4e68697d9d5aed55cef5c96aabc3376bcad9f81` | 16,440,776 already local | MIT |
| Kronos-small | Tokenizer-base | 512 | 24.7M | `901c26c1332695a2a8f243eb2f37243a37bea320` | 98,980,656 | MIT |
| Kronos-base | Tokenizer-base | 512 | 102.3M | `2b554741eca47781b64468546e77fef3e85130e6` | 409,264,008 | MIT |
| Tokenizer-2k | — | — | — | `26966d0035065a0cae0ebad7af8ece35bc1fb51c` | already local | MIT |
| Tokenizer-base | — | — | — | `0e0117387f39004a9016484a186a908917e22426` | 15,842,368 | MIT |
| Kronos-large | Tokenizer-base | 512 | 499.2M | unpublished | — | — |

Compatibility notes:

- Same `KronosPredictor.predict(..., T, top_p, sample_count)` API. `predict` returns a sample-averaged frame, not a median.
- Small/base `max_context=512`. Current `context_bars=256` fits. The benchmark may also measure lookback 512 for small/base; default context stays 256 until a later accepted selection.
- Upstream examples use CUDA. This project will measure CPU and MPS only. CUDA is unused.
- Missing volume/amount upstream fills are still forbidden. Keep the accepted missingness rules.
- Vendored adapter already used for mini can be reused; tokenizer/model pins must become candidate-specific.

Published accuracy evidence, **not** this engine’s M1 task:

- Paper Table 1 evaluates small/base/large. Kronos-mini is released on Hugging Face but is not in that paper table.
- Paper Table 2 reports Kronos-small price-series RankIC `0.0254`. The paper states forecasting quality improves as model size scales. Those RankIC figures are path-correlation metrics on the authors’ markets/frequencies, not a US equity M1 close forecast and not an options premium forecast.
- Paper inference notes: lower temperature (about `T≈0.6`) is preferred for price/return forecasting; more sampled paths improve IC/RankIC at extra compute cost.
- Independent GitHub issue [#354](https://github.com/shiyu-coder/Kronos/issues/354) reports Kronos-mini daily AAPL MAPE worse than persistence. That is not a maintainer benchmark and is not this M1 horizon set. It is a caution against treating mini as quality-leading.

### 5.2 Chronos

Official sources: [chronos-forecasting 3.0.0](https://pypi.org/project/chronos-forecasting/3.0.0/) / git tag `e92ce1f306e69c4a2f734057178dc33b7d11e218`; Hugging Face cards; [Amazon Science Chronos-3 post](https://www.amazon.science/blog/introducing-chronos-3-steering-forecasts-with-natural-language). Package LICENSE is Apache-2.0. Local extra already has `chronos-forecasting==3.0.0`.

| Model | Params | Official file size | HF revision observed | `model.safetensors` HEAD bytes | License | Official device guidance |
|---|---|---|---|---|---|---|
| Chronos-2 | 120M | ~478 MB local already | `29ec3766d36d6f73f0696f85560a422f50e8498c` | 477,930,472 already local | Apache-2.0 | GPU and CPU documented; MPS not claimed |
| Chronos-3 Small | 156M | 311 MB | `807c03969daac1d7048aa2af2b7dadcee11d4747` | 311,325,628 | Apache-2.0 | CPUs with many cores, or GPU |
| Chronos-3 Base | 473M | 947 MB | `82143e8cca0640097599f53020829e66423e1f20` | 946,782,092 | Apache-2.0 | **requires a GPU** |
| Chronos-3 Large | 1.5B | 3.02 GB | `7145d9f8c5e26d06b13dd03a26cb3276e22be9f6` | 3,015,053,300 | Apache-2.0 | **requires a GPU** |

Local package inspect without loading weights:

- `Chronos3Pipeline.predict_df` exists.
- `cross_learning` default is `True`.
- optional `text=` exists and must remain unused / `None`.
- Do not install `chronos-forecasting[text]`. Text steering would download a 0.6B / 1.2 GB Qwen embedding encoder and can call an LLM translator. That path is forbidden.

Published skill vs Seasonal Naive, official cards, **general time series, not IV or option premium**:

| Model | fev-bench SQL | GIFT-Eval WQL | TIME WQL | fev-bench MASE | GIFT-Eval MASE | TIME MASE |
|---|---|---|---|---|---|---|
| Chronos-3 Large | 53.5 | 56.9 | 48.5 | 43.0 | 36.3 | 38.5 |
| Chronos-3 Base | 53.1 | 56.4 | 48.4 | 42.6 | 35.6 | 38.4 |
| Chronos-3 Small | 52.6 | 55.9 | 48.1 | 41.9 | 34.9 | 37.9 |
| Chronos-2 | 47.3 | 51.5 | 44.4 | 35.5 | 30.2 | 33.8 |

Chronos-3 cards also state max context 32,768 and 103 quantile levels. Phase 4 still forecasts the five M1 horizons only. For a single IV or premium series, set `cross_learning=False` unless a later review accepts grouped learning.

MPS on this Mac is **unverified** for every Chronos-3 size. Official “requires a GPU” is not evidence that Apple MPS works. CPU attempts are still required because the owner asked for CPU and MPS measurements. If a size cannot load or infer on a device, record fail-closed unavailability; do not substitute another size silently.

### 5.3 Host, disk, and current local artifacts

Host: MacBook Air M4, 24 GB RAM (`hw.memsize=25769803776`), arm64, macOS 26.5.2.

Already local from accepted 4A–4G: Kronos-mini, Tokenizer-2k, Chronos-2. Gitignored `models/` measured `510250594` bytes during the HOLD weighted rerun.

Observed free space during amendment research: `9842892800` bytes; `df` reported about 9.2 GiB free. Additional candidate safetensors sum to about 4.80 GB before config/tokenizer extras. Sequential download can fit only if the 1 GiB reserve remains at download time. If Chronos-3-large would breach the reserve, stop before that download and report the blocker.

---

## 6. Expanded benchmark protocol (after amendment ACCEPT only)

Synthetic fixtures only. Label every artifact synthetic. No predictive-accuracy claim.

Candidates, loaded one at a time:

1. Kronos-mini (already local; remeasure after HOLD fences)
2. Kronos-small
3. Kronos-base
4. Chronos-2 (already local; remeasure)
5. Chronos-3 Small
6. Chronos-3 Base
7. Chronos-3 Large

For each candidate and each of CPU and MPS, if the device probe succeeds:

- cold latency: process-local first load + first forecast
- warm latency: at least 20 repeats if the candidate finishes in reasonable time; otherwise record the actual `n` and do not invent p99
- p50 / p95 / p99
- peak RSS / MPS allocated memory if available
- disk consumption of that candidate’s files
- throughput: forecasts per second on the synthetic 32-bar, five-horizon job
- finite, nonnegative, correctly timestamped outputs
- fail-closed behavior on load error, OOM, NaN/Inf, timestamp mismatch

Kronos sampling grid, same synthetic request:

- `T` ∈ {0.6, 0.8, 1.0}
- `top_p` ∈ {0.8, 0.9, 1.0}
- `sample_count` ∈ {1, 4, 8, 16}
- fixed seed
- record latency/memory of the grid, not a quality ranking from synthetic paths

Also record whether lookback 256 vs 512 changes small/base latency. Do not change committed defaults in the benchmark PR until selection review.

Chronos-3 inference settings:

- `text=None`
- no `[text]` extra
- `cross_learning=False` for the single-series IV/premium jobs
- `batch_size=1`
- same 0.1/0.5/0.9 recording rule as Chronos-2 unless the adapter documents the actual returned levels

Stop conditions during the expanded benchmark:

- free space would fall below 1 GiB
- repeated OOM or jetsam on a candidate/device
- model load attempts a network fetch after the explicit download step
- Chronos-3 tries to download or initialize the text encoder
- any path would persist real market data or enable live trading

Existing Kronos-mini / Chronos-2 CPU/MPS numbers remain engineering evidence for the current implementation. They are not a substitute for the expanded candidate matrix.

---

## 7. Provisional model recommendation

These recommendations are **unpublished until the expanded hardware benchmark exists**. They use published accuracy evidence only as a prior, then require measured M4 feasibility. They are not a claim of trading edge.

Selection rule after measurement:

1. Drop any candidate that cannot load offline, cannot produce finite aligned outputs, or breaches RAM/disk stop conditions on that device.
2. Among remaining candidates, prefer the published accuracy leader for that task family.
3. If the published leader is infeasible on both CPU and MPS, step down to the next published size that is feasible.
4. Keep Kronos-mini and Chronos-2 as measured fallbacks if larger candidates fail closed.
5. Device choice follows measured warm latency and memory, not vendor CUDA examples.

Provisional priors, before hardware measurement:

| Task | Quality prior | Why | Hardware caveat |
|---|---|---|---|
| Underlying M1 close | Kronos-base, then small, then mini | Paper evaluates small/base/large and reports size scaling; mini is absent from the paper table and has an independent daily persistence caution | small/base context 512; MPS/CPU for small/base unmeasured here |
| IV and observed-mid premium | Chronos-3 Large, then Base, then Small, then Chronos-2 | Official skill tables rank Large > Base > Small > Chronos-2 on general TS benchmarks | cards say Base/Large require a GPU; MPS unverified; published skill is not IV/premium accuracy |

If Chronos-3 Large cannot run on this 24 GB Mac, the provisional IV/premium candidate becomes Chronos-3 Base if Base runs, otherwise Small. Chronos-2 remains the accepted fallback already measured on CPU and MPS.

No default config change is proposed in this plan PR. `kronos_model=Kronos-mini` and `chronos_model=chronos-2` stay until a later implementation/selection review.

---

## 8. Implementation sequence after this plan is accepted

This plan PR does none of the following.

| ID | Work | Exit evidence |
|---|---|---|
| **4H** | Pin expanded revisions; extend explicit download script; license/hash scan; still no silent download | Pin table, hashes after authorized download |
| **4I** | Candidate adapters reuse HOLD fences; Chronos-3 without text | Offline load, finite outputs, identity includes candidate pins |
| **4J** | Sequential CPU/MPS benchmark and Kronos sampling grid | Actual cold/warm/p50/p95/p99, memory, disk, throughput |
| **4K** | Provisional selection report from published evidence + measured hardware | PROGRESS recommendation; defaults unchanged unless a later review accepts a default change |

Weights download remains an explicit authorized step after 4H pins. CI stays offline and weight-gated.

Independent review is required before merge of this plan and before the expanded implementation. The author cannot count this document as review.

---

## 9. Validation for this plan PR

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast pytest -q
uv run --locked python scripts/scan.py
# defaults unchanged: forecasting.enabled=false, Kronos-mini, chronos-2
```

No expanded weight download. No Chronos-3 inference. No G1 work.

---

## 10. Stop conditions

Stop and return to the owner if:

- amendment review rejects Chronos-3 or larger Kronos candidates
- combined lock cannot load Chronos-3 from the already pinned `chronos-forecasting==3.0.0` without the text extra
- disk reserve would be breached by the candidate set
- any candidate requires paid inference or an LLM translator
- PR #10 HOLD corrections are rejected and the expanded models would inherit those defects

No Phase 5 work.

---

## Appendix A. Accepted 4A–4G plan that still binds current implementation

The accepted Phase 4 plan and [comment 7756900865](https://github.com/heyronith/options/pull/9#issuecomment-7756900865) remain the contract for Kronos-mini / Chronos-2 implementation on PR #10, including HOLD corrections. This amendment adds candidates and a quality-first benchmark; it does not relax leakage, synthetic-only, worker isolation, or safety defaults.
