# Project progress

## December 15, 2026 — PR #10 HOLD engineering corrections

Independent review [comment 7757281602](https://github.com/heyronith/options/pull/10#issuecomment-7757281602) held Phase 4 engineering acceptance at `8357031522208db841844eb5f9f3e7fef05afe59`. This revision addresses those concrete defects on `phase-04-forecast-impl`. It does **not** add Chronos-3, download new weights, persist real data, enable live trading, or start Phase 5. G1 remains deferred. `forecasting.enabled` stays `false`. This correction is **not** independently accepted.

### Corrections

1. **Horizon / series.** Non-aligned cutoffs keep the nominal bar horizon and record exact `elapsed_to_target_ns`. `valid_until` is the target timestamp and cannot extend past it. Elapsed targets are rejected. Leakage now requires M1 duration on every candle, matching symbol, synthetic quality, current candle generation, session membership, and chronological availability. Option series require contract identity, trusted synthetic fixture provenance, exact M1 alignment to the candle grid, and a last endpoint equal to the last candle end. Chronos verifies returned length, `item_id`, timestamps, finite nonnegative values, and quantile order.
2. **Synthetic provenance.** Runtime freeze rejects non-synthetic runtimes and candle quality before freeze. Series points use an explicit trusted synthetic fixture provenance. Freeze records run/clock domain, generations, revision, and an exact contract snapshot; multiple observational contracts without `contract_id` fail closed. The worker revalidates dumped requests so `model_copy` cannot bypass schema checks. Phase 3 committed/reconstructed frames and candles can freeze the same forecast input/identity on local synthetic replay.
3. **Worker / registry.** Workers read an owner-published monotonic health fence instead of probing mutable runtime state. Registry health cannot reset backward. Snapshot/get hide expired items and prune. Diagnostics are bounded. Obsolete queued/in-flight work is rejected on reconnect, clock fault, revision change, and shutdown. A timeout latches the in-flight future until it finishes; there is no overlapping submit and no late publication after close. Coalesce keys include run, clock domain, symbol, and contract. Queue wait is enqueue→dequeue monotonic time.
4. **Reproducibility.** Forecast identity includes sampling temperature/top_p, tokenizer/model hashes, device, target timestamp, option expiry/units, contract, clock domain, and revision. Same-id conflicting outputs are rejected; baseline points must match exactly and model points use the declared `0.05` tolerance. Generated timestamps are actual completion times. Monotonic expiry is checked.

### Validation commands and observed results

```text
uv lock --check --python 3.12.13
# lock valid
uv run --locked --extra storage --extra forecast pytest -q
# 250 passed, 8 skipped (6 local-weight tests + 2 live R2)
OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast pytest -q
# 256 passed, 2 skipped (live R2; not re-run)
```

Actual local Kronos-mini and Chronos-2 inference still ran on all five horizons after the HOLD fixes. These are synthetic engineering measurements, not predictive accuracy.

Warm/cold harness after HOLD fixes: 32-bar synthetic context, `sample_count=8`, batch 1, five warm repeats. With `n=5`, recorded p95 and p99 equal the slowest of those five samples.

| Path | Device | Cold ms | Warm p50 / p95 / p99 ms | RSS MB after path |
|---|---|---|---|---|
| Kronos-mini | CPU | 596.98 | 24.22 / 24.77 / 24.77 | 338.23 |
| Chronos-2 IV | CPU | 2673.54 | 34.02 / 37.83 / 37.83 | 918.83 |
| Chronos-2 premium | CPU | 366.66 | 40.64 / 47.58 / 47.58 | 918.83 |
| Kronos-mini | MPS | 471.84 | 10.16 / 11.20 / 11.20 | 918.83 |
| Chronos-2 IV | MPS | 387.77 | 17.02 / 19.90 / 19.90 | 962.27 |
| Chronos-2 premium | MPS | 370.84 | 15.02 / 15.77 / 15.77 | 962.27 |

Disk at this benchmark: free `9865355264` bytes; gitignored models `510250594` bytes.

Cumulative owner-loop enqueue+bus (n=20, MPS worker in flight): p50 `0.067` ms, p95 `0.123` ms, p99 `1.299` ms. One cumulative job after runtime stop to freeze the replay clock: queue wait `0.043` ms; worker inference `386.21` ms; 45 forecasts; process RSS `965.63` MB.

Expanded Kronos-small/base and Chronos-3 downloads/benchmarks have **not** started. They wait for independent review of the amended Phase 4 plan.

## December 15, 2026 — PR #9 merged; Phase 4A–4G synthetic forecasting submitted

**Owner-authorized merge of PR #9** at independently accepted plan head `dc1d07a8962a098471c2b8714f2d21fc9d275af1` (independent ACCEPT [comment 7756900865](https://github.com/heyronith/options/pull/9#issuecomment-7756900865)). Merge commit `6ed881d10edc202d163d70bb39a8373cec5036c0`. Implementation branch: `phase-04-forecast-impl`.

Owner authorization for this step: merge PR #9, proceed with 4A–4G incorporating the review clarifications, install required dependencies, download pinned model weights, complete actual local inference with both models, cumulative integration testing, and performance benchmarking, then submit for independent acceptance. **G1 remains deferred. No real-data persistence, live trading, or Phase 5.** `forecasting.enabled` stays `false`. Storage/R2/orders/live remain disabled.

This implementation is **not** independently accepted. The author cannot count this record as review.

### Pins, licenses, and local artifacts

Public source/lock check and download: 2026-12-15. Combined lock succeeded. Chronos-2 loads from `chronos-forecasting==3.0.0` without selecting Chronos-3. Transformers 5.27.1 requires `huggingface-hub>=2.4.0`, so Kronos upstream `huggingface_hub==0.33.1` was not pinned; lock uses `huggingface-hub==2.7.0`.

| Artifact | Pin | License |
|---|---|---|
| Kronos source | GitHub `67b630e67f6a18c9e9be918d9b4337c960db1e9a` | MIT |
| `NeoQuasar/Kronos-mini` | `f4e68697d9d5aed55cef5c96aabc3376bcad9f81`; `model.safetensors` sha256 `a7d5f37e2e9fbd9891f7d7d4f72574512dd1f704fee14223e0a8cd0fbf54197c` | MIT |
| `NeoQuasar/Kronos-Tokenizer-2k` | `26966d0035065a0cae0ebad7af8ece35bc1fb51c`; safetensors `b97ec46b3b72160509e289183eaf7bdf5f0dac5bb9b49522f6d46638a99a8717` | MIT |
| `chronos-forecasting` | 3.0.0 / tag `e92ce1f306e69c4a2f734057178dc33b7d11e218` | Apache-2.0 |
| `amazon/chronos-2` | `29ec3766d36d6f73f0696f85560a422f50e8498c`; safetensors `ddcda3c7508bf2528087723e98a20707cc04b7f370ae275a9fd88078ddba4f42` | Apache-2.0 |
| torch / transformers / accelerate / numpy / pandas | 2.15.0 / 5.27.1 / 1.16.0 / 2.5.5 / 2.2.2 | as packaged |

`forecast` extra: `chronos-forecasting==3.0.0`, `torch==2.15.0`, `transformers==5.27.1`, `accelerate==1.16.0`, `numpy==2.5.5`, `pandas==2.2.2`, `einops==0.8.1`, `safetensors==0.8.0`, `huggingface-hub==2.7.0`, `tqdm==4.67.1`.

Weight download (owner-authorized, explicit flags only):

```text
uv sync --extra dev --extra storage --extra forecast --locked --python 3.12.13
OPTIONSBETA_FORECAST_DOWNLOAD=1 uv run --locked --extra forecast python scripts/download_forecast_weights.py --authorize-download
```

Weights live in gitignored `models/`. Local load is offline (`local_files_only=True`) and fail-closed on missing files or SHA-256 mismatch. No Hugging Face token was used.

### Review clarifications implemented

- Kronos uses a vendored adapter with `auto_regressive_inference(..., return_samples=True)` and reports a **sample mean**, not a median. Empirical 0.1/0.5/0.9 values are labeled `uncalibrated_empirical_sample_paths`. Sampling temperature/top_p/seed/sample_count, input digest, model/tokenizer hashes, and device are recorded.
- Missing amount is rejected unless `allow_amount_proxy=true`. Proxy amount is labeled `adapter_proxy_volume_times_mean_ohlc` and is never treated as observed amount. Candle `volume` remains required by schema, so missing volume cannot silently zero-fill.
- Last complete bar end and cutoff stay distinct. Targets are `bar_end + k * interval`. Stale/misaligned bars, gaps, session crossings, expiry crossings, and leaky future covariates are rejected. IV unit is `annualized_decimal`. Premium target is `observed_mid_not_executable` with contract identity. Missing IV is not reconstructed.
- Runtime freeze copies current complete candles, generations, cutoff, and monotonic sample from `MarketRuntime.measure()`. Registry publication fences generation, stream generation, clock fault, digest mismatch, and expiry. Forecast tap is nonblocking, byte-bounded, and not an EventBus subscriber.
- CI uses a forecast-enabled cumulative lane. Weight tests stay skipped unless `OPTIONSBETA_FORECAST_WEIGHTS=1`.

Synthetic fixtures: 2026-12-14 regular session, `SIM` M1 candles, optional synthetic IV and observed-mid series. Runtime integration uses the existing synthetic Feed/MarketRuntime path. These are not observed market records.

### Measured local results (M4; synthetic engineering only)

No predictive-accuracy, calibration, or executable-premium claims.

Actual local inference produced outputs for Kronos-mini and Chronos-2 on all five horizons `[60, 180, 300, 600, 900]`, plus no-change and drift baselines. Seeded Kronos repeats stayed within the declared `Decimal("0.05")` tolerance. Cumulative runtime freeze → worker produced **45** forecasts (5 horizons × 9 records). Devices selected: MPS for `inference_device=auto`.

Warm/cold harness: 32-bar synthetic context, `sample_count=8`, batch 1, five warm repeats. With `n=5`, the recorded p95 and p99 equal the slowest of those five samples.

| Path | Device | Cold ms | Warm p50 / p95 / p99 ms | RSS MB after path |
|---|---|---|---|---|
| Kronos-mini | CPU | 317.17 | 15.36 / 21.15 / 21.15 | 325.61 |
| Chronos-2 IV | CPU | 1653.03 | 28.79 / 38.12 / 38.12 | 909.78 |
| Chronos-2 premium | CPU | 421.67 | 22.07 / 22.66 / 22.66 | 909.78 |
| Kronos-mini | MPS | 419.77 | 12.56 / 13.56 / 13.56 | 909.78 |
| Chronos-2 IV | MPS | 406.95 | 13.21 / 13.47 / 13.47 | 1027.92 |
| Chronos-2 premium | MPS | 358.09 | 20.65 / 24.92 / 24.92 | 1027.92 |

Disk at benchmark: free `11104141312` bytes; gitignored models `510250594` bytes. 1 GiB reserve remained.

Cumulative owner-loop enqueue+bus (n=20, MPS worker in flight): p50 `0.056` ms, p95 `0.080` ms, p99 `1.281` ms. One cumulative job: queue wait `2.449` ms; worker inference for all horizons/models/baselines `448.97` ms; process RSS `947.86` MB.

Chronos timestamps are converted to timezone-naive UTC because `chronos-forecasting` 3.0.0 `normalize_df` views datetime64 as int64.

### Validation commands and observed results

```text
uv lock --check --python 3.12.13
# lock valid
uv run --locked --extra storage --extra forecast pytest -q
# first local run: 241 passed, 8 skipped (6 local-weight tests + 2 live R2)
OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast pytest -q
# 247 passed, 2 skipped (live R2; not re-run)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
# defaults: offline_replay, mock broker, storage/r2 disabled,
# forecasting.enabled=false, Kronos-mini / chronos-2, orders/live off
```

GitHub Actions on `2e9fb83` failed `test_full_queue_gaps_without_blocking_owner_loop`: all six enqueues were accepted, so the bounded analytics queue never dropped. The worker was only delayed by `time.sleep(0.05)` and could drain on a fast runner. The test now holds `on_batch` until the enqueue burst finishes, which keeps the original isolation assertion without relying on scheduler timing.

Local weight tests: `tests/test_forecast_weights_local.py`, `tests/test_forecast_integration.py`, `tests/test_forecast_benchmark_local.py`.

### Limitations

- Synthetic engineering validation only. No real-data accuracy, walk-forward PnL, or edge.
- Forecasts are hypotheses, uncalibrated, and not executable option prices.
- Inference timeout is enforced at the worker future; an in-flight kernel is not preempted.
- Runtime candles omit `amount`; the cumulative path enables the labeled amount proxy. Default config still rejects missing amount.
- G1 unresolved; no real persistence; no live trading; no Phase 5.

## December 15, 2026 — PR #8 merged; Phase 4 plan submitted

**Owner-authorized merge of PR #8** at independently accepted head `371a30fa599fac2d71db8f5d76eaf6a0e47f2c9e` (independent ACCEPT [comment 7756032594](https://github.com/heyronith/options/pull/8#issuecomment-7756032594)). Merge commit `71c07527fdf17fcc5f9bfd690158089d564c63c9`. Local `main` is at `71c0752`.

**Owner sequencing amendment:** defer **3E** and **3F-real** until licensing is resolved; **stop further G1 investigation for now**. G1 remains unsatisfied. Real persistence and live trading stay disabled. Phase 4 may proceed on synthetic engineering data; real-data accuracy evaluation is deferred until permitted data exists.

**This PR is plan only.** [PHASE4_PLAN.md](PHASE4_PLAN.md) is submitted for independent review. No Kronos/Chronos implementation, no weight download, no torch/chronos lock change, no forecasting enablement.

### Post-merge local validation on `main` (`71c0752`)

```text
uv run --locked --extra storage pytest -q
# 227 passed, 2 skipped (live; not re-run)
uv lock --check --python 3.12.13
# lock valid
uv run --locked python scripts/scan.py
# index and reachable history scan passed
# defaults: offline_replay, mock broker, storage.enabled=false,
# allow_real_market_persistence=false, r2.enabled=false, orders/live off
```

GitHub Actions does not run on `main` pushes (workflow is `phase-*` and PRs to `main`). PR #8 head `371a30f` CI was green before merge.

### Read-only public-source check for the Phase 4 plan (2026-12-15)

No packages installed and no weights downloaded. Observed:

- Kronos `master` `67b630e67f6a18c9e9be918d9b4337c960db1e9a`; Kronos-mini `f4e68697…`; Tokenizer-2k `26966d00…`
- `chronos-forecasting` 3.0.0 (`v3.0.0` `e92ce1f306e69c4a2f734057178dc33b7d11e218`) still exports `Chronos2Pipeline`; README recommends Chronos-3, which is out of V1 scope
- `amazon/chronos-2` HF SHA `29ec3766d36d6f73f0696f85560a422f50e8498c`
- torch 2.15.0 current on PyPI; local lock still has no numpy/pandas/torch

Combined lock compatibility, MPS, and local inference remain unverified until an implementation PR after plan ACCEPT.

### Plan-branch validation (`phase-04-forecast-plan`)

Docs-only change. Cumulative offline suite rerun:

```text
uv lock --check --python 3.12.13
# lock valid
uv run --locked --extra storage pytest -q
# 227 passed, 2 skipped (live; not re-run)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
# defaults: offline_replay, mock broker, storage/r2 disabled, orders/live off
# forecasting models remain Kronos-mini / chronos-2
```

## December 15, 2026 — PR #8 final narrow corrections (comment 7755956082)

**Two narrow residuals** from [comment 7755956082](https://github.com/heyronith/options/pull/8#issuecomment-7755956082). No live Cloudflare rerun. Submitted for final 3F-synthetic acceptance. G1 licensing still unresolved. No Phase 4.

| # | Residual | Fix |
|---|---|---|
| 1 | `BotoConfig(retries={'max_attempts': 1})` allows one retry after the initial call | `retries={'total_max_attempts': 1, 'mode': 'standard'}`; regression asserts effective client config |
| 2 | Row cap checked after full Parquet decode | Footer `metadata.num_rows` vs remaining cap **before** `.read()` / `to_pylist` on selected DuckDB and replay paths |

Stable `.local/r2_usage_ledger.json` retained bytes are raised to a **1 MiB** floor so allocation conservatively covers pre-ledger synthetic objects (documented live puts summed under that bound). Ledger Class A/B/`bytes_put` are **reservations for fail-closed gating, not Cloudflare billing**.

### Validation

```text
uv run --locked --extra storage pytest tests/test_r2_publisher_offline.py tests/test_r2_client_prep.py -q
# 19 passed
uv run --locked --extra storage pytest -q
# 227 passed, 2 skipped (live; not re-run)
uv lock --check --python 3.12.13
# lock valid
uv run --locked python scripts/scan.py
# index and reachable history scan passed
# config defaults: offline_replay, mock broker, storage/r2 disabled, orders/live off
```

GitHub Actions on the new head is the cumulative CI check. Full decoded-byte/memory capacity and scalable direct remote range scans remain production-real readiness items, not 3F-synthetic scope.

## December 15, 2026 — PR #8 remaining safeguards (comment 7755798521)

**Cumulative live evidence accepted.** Remaining HOLD items from [comment 7755798521](https://github.com/heyronith/options/pull/8#issuecomment-7755798521) addressed with no architectural expansion. Owner storage authorization noted; **G1 licensing still outstanding**. No real market data / Phase 4.

| # | Safeguard | Fix |
|---|---|---|
| 1 | HEAD load then later CAS etag reread | One coherent HEAD body+etag snapshot for load and CAS; conditional first HEAD create; exclusive publisher lock across publish/orphan cleanup; stale CAS rejected |
| 2 | Budget charged after SDK put; process-reset ledger | Durable reserve **before** each network attempt; failed attempts counted; ledger RMW serialized; live tests use stable `.local/r2_usage_ledger.json`; retained `bytes_put` survives month rollover |
| 3 | Unverified spill + unbounded in-memory reads | Spill/materialize route removed; rights+path checks on selected reads; sequential Arrow aggregation with `max_rows` on DuckDB bounds and replay |

### Validation

```text
uv run --locked --extra storage pytest -q
# 224 passed, 2 skipped (live)
OPTIONSBETA_R2_LIVE=1 uv run --locked --extra storage pytest tests/test_r2_synthetic_live.py -q
# 2 passed (one final live run)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

This-run live evidence (no secrets): synth ≈89 KB put / 14 A / 270 B; cumulative 41 rows, loop p95 ≈1.71 ms. Persistent ledger after the live run: 320,977 retained bytes, 40 A / 794 B (not a provider bill). `storage.r2.enabled` remains false.

## December 15, 2026 — PR #8 residual close-out (comment 7755055333)

**HOLD residuals addressed** on [PR #8](https://github.com/heyronith/options/pull/8) per [comment 7755055333](https://github.com/heyronith/options/pull/8#issuecomment-7755055333). Connectivity already accepted; no credential changes. G1 pending; no real market data / Phase 4.

| # | Residual | Fix |
|---|---|---|
| 1 | Full-corpus materialize before DuckDB | Manifest-selected verified `get_bytes` → in-memory Arrow/DuckDB; spill only after checksum; run-scoped selection |
| 2 | HEAD digest ignored; no CAS; batch-only dedup; live `orphan_keys` empty | HEAD key↔sha256↔body verify; HEAD `IfMatch` CAS; partial-overlap row identity dedup; bounded `list_keys` orphan recovery scoped by `run_id` |
| 3 | Process-local budgets; unbounded get; unused pool | Persistent `R2BudgetLedger`; streaming get with `max_bytes`; `ThreadPoolExecutor` for `aput`/`aget`/`ahead`; soft alert / hard fail |
| 4 | Fixture-only live test | Cumulative `MarketRuntime→AnalyticsTap→R2→DuckDB→reconstruct_from_observations` with candles/watermark, durable catalog restart, orphan/duplicate, loop/RSS metrics |

### Validation

```text
uv run --locked --extra storage pytest -q
# 217 passed, 2 skipped (live)
OPTIONSBETA_R2_LIVE=1 uv run --locked --extra storage pytest tests/test_r2_synthetic_live.py -q
# 2 passed
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Evidence (no secrets): `artifacts/r2_g2_synth_usage.json` (≈75 KB put, 14 A / 240 B, ~\$0), `artifacts/r2_g2_cumulative_metrics.json` (41 rows, loop p50 ≈1.0 ms). `storage.r2.enabled` remains false.

## December 15, 2026 — G2 synthetic R2 implementation (3F-synth)

**Owner authorization:** G2 synthetic R2 authorized with ceilings 2 GB / 50k Class A / 500k Class B / soft $2 / hard $5. G1 remains pending. No real market data, Webull auth, orders, or Phase 4.

**Branch:** `phase-03f-synth-r2` (follows merged PR #7 prep on `main`).

| Component | Status |
|---|---|
| Live `LiveR2Client` (boto3, exact endpoint host, authorized bucket) | Implemented |
| Async uploads (pool executor `aput_bytes`) | Implemented |
| Integrity (sha256 metadata, post-put body verify) + immutable parts | Implemented |
| Manifest-last + HEAD digest/CAS | Implemented (residual close-out) |
| Orphan cleanup (live list) + selected DuckDB + replay | Implemented (residual close-out) |
| Committed YAML `storage.r2.enabled` | Remains **false** |
| Offline unit tests | Green |
| Live + cumulative validation | Green (see residual close-out) |

Credentials never logged. `.env` ignored/untracked. G1 still pending.

## December 15, 2026 — PR #6 merged; G2 synthetic R2 prep (G1 pending)

**Owner-authorized merge** of [PR #6](https://github.com/heyronith/options/pull/6) after ACCEPT [comment 7754480723](https://github.com/heyronith/options/pull/6#issuecomment-7754480723) — head `5683493` → merge `015ceb0`.

| Item | Status |
|---|---|
| 3A–3D | Complete (disabled local synthetic foundation) |
| G1 / 3E | **Pending** — no invented scope; await redacted agreements for extraction |
| G2 / 3F-synth | **Prep only** — Cloudflare step-by-step + offline `ObjectStore`/`FakeObjectStore`; live client fail-closed until owner G2 reply |
| Real persistence / Phase 4 | Not started |

Branch: `phase-03f-synth-r2-prep`. Official R2 pricing rechecked **2026-12-15**. Defaults remain off. No bucket/token creation by the agent; no real market data.

## December 15, 2026 — PR #5 merged: 3A–3D synthetic foundation complete

**Owner-authorized merge** of [PR #5](https://github.com/heyronith/options/pull/5) after independent ACCEPT [comment 7752585397](https://github.com/heyronith/options/pull/5#issuecomment-7752585397).

| Item | Value |
|---|---|
| Exact accepted head | `646ca2e41a8b7d3c18d95363417bdcd2f7e69262` |
| Merge commit on `main` | `4846b3ca8b748f8c0396ffc1c5c22a3ea4960dbc` |
| Bar closed | **Phase 3 synthetic foundation (3A–3D)** — disabled, fixtures-only local storage |
| Not closed | G1 rights, G2 R2, 3E/3F, real persistence, orders, Phase 4 |

### Cumulative Phase 0–3 validation (post-merge `main`)

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
# 208 passed, 1 existing Paho TLS warning
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
# index and reachable history scan passed
# config defaults: storage.enabled=false, allow_real_market_persistence=false, r2.enabled=false, mode=offline_replay
```

### Remaining Phase 3 (blocked on owner)

| Next | Gate | Owner action package |
|---|---|---|
| 3E | G1 | [docs/G1_OWNER_EVIDENCE_PACKAGE.md](docs/G1_OWNER_EVIDENCE_PACKAGE.md) |
| 3F-synth | G2 | [docs/G2_R2_SETUP_PACKAGE.md](docs/G2_R2_SETUP_PACKAGE.md) |
| 3F-real | G1+G2 + per-session Webull auth | Same packages + explicit session approval |

**No Phase 4.** No R2 provisioning, credentials, real collection, or live orders in this update.

## December 15, 2026 — PR #5 residual corrections (comment 7752329460)

**Two narrowly scoped residuals** from [comment 7752329460](https://github.com/heyronith/options/pull/5#issuecomment-7752329460) after ACCEPT of substantive `bb9cb29` fixes. No architecture expansion.

| # | Residual | Fix |
|---|---|---|
| 1 | Flat `termination` masks unclosed run A when closed run B sorts last; invented `close_run` cutoff=1 | `reconstruct_all` requires explicit `run_id`+`clock_domain_id` when multiple groups (reject ambiguous); single-group continuum only; watermark `lost_before` covers all-dropped; `close_run` uses paired runtime clock (never invents cutoff=1) |
| 2 | B3 only asserted any valid frame (baseline satisfied) | Assert exact post-pressure `frame_seq` is valid `PAIRED`; exact missing vs attempted; invalid ⊇ storage-loss seqs; `undrained==0` after `close(wait=True)` |

### Validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
# 208 passed
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Submitted for final synthetic foundation acceptance. No merge/Phase 4 without owner authorization after ACCEPT.

## December 15, 2026 — PR #5 acceptance failures (comment 7751242550)

**HOLD addressed** on [PR #5](https://github.com/heyronith/options/pull/5) per [comment 7751242550](https://github.com/heyronith/options/pull/5#issuecomment-7751242550). Focused corrections only; acceptance criteria not weakened.

| # | Finding | Fix |
|---|---|---|
| 1 | Quote drop → stored valid `NO_PAIR` | Live admission always retained on pairs (`enqueue_status`); frame kind from live pairs; `storage_loss_json` + reconstruct invalidate; B3 asserts valid complete frames before/after pressure |
| 2 | Trailing loss needs in-memory `frames_attempted` | `close_run` watermark (`run_closed`, `attempted_so_far`); per `(run_id, clock_domain)` grouping; byte + item frame reserves; watermark trailing-loss test without caller attempted |
| 3 | Weak clock/no-pair/reconnect oracles | Forced runtime JumpClock fault, omit→`NO_PAIR`, `ConnectionError` reconnect with generation advance; independent `views_equivalent` including candle digests |
| 4 | Value-equal `CaptureOrigin` forge / A2 only REAL | Identity-only origin (`is`); factories bind quality/session; public mint closed; A2 denies REAL + forged origin + relabel |

### Validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
# 206 passed
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

No merge, R2 provisioning, real retention/auth, or Phase 4. Awaiting independent review.

## December 15, 2026 — PR #5 re-review fixes (comment 7751041740)

**HOLD addressed** on [PR #5](https://github.com/heyronith/options/pull/5) per [comment 7751041740](https://github.com/heyronith/options/pull/5#issuecomment-7751041740).

| # | Finding | Fix |
|---|---|---|
| 1 | Decision-frame starvation under queue pressure (CI B3: 0 frames) | Reserved frame slots in `AnalyticsTap`; lost frame sequences + `lost_before_json`; `reconstruct_all` detects missing sequences/intervals; B3 asserts frame before/during/after pressure |
| 2 | Phantom candle lineage / unchanged `sequence=None` | `_seen_candle` advances only after successful enqueue; unchanged refs keep durable sequence; reconstruct validates digest/revision/interval/clock domain from stored rows; dropped enqueue invalidates frame |
| 3 | Weak equivalence / fabricated clock-fault oracle | Stricter `views_equivalent` (gap_id, generations, candles); runtime JumpClock clock-fault + omit paths; gap_id preserved for frames before snapshot clear |
| 4 | Caller-string origins / denylist workaround | `CaptureOrigin` tokens + `source_authority`; denylist removed; synthetic session required for every frame/candle/quote; real runtime denies all persistence |
| 5 | G1/G2 package gaps | G1: derived_use, feeds/source, revocation/review; G2: Dec 8 2026 pricing, projected GB/ops, ceilings |

### Validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
# 204 passed
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

No merge, R2 provisioning, real retention/auth, or Phase 4.

## December 15, 2026 — PR #5: A–C synthetic foundation + G1/G2 owner packages

**Branch:** `phase-03-deferred-correctness-replay` ([PR #5](https://github.com/heyronith/options/pull/5)).  
**Owner authorization:** complete Phase 3 plan with independent-review clarifications [comment 7749939381](https://github.com/heyronith/options/pull/5#issuecomment-7749939381).  
**Charter:** [docs/PHASE3_DEFERRED.md](docs/PHASE3_DEFERRED.md). Superseded residuals addressed in re-review section above.

### Parallel owner packages (no provisioning)

- [docs/G1_OWNER_EVIDENCE_PACKAGE.md](docs/G1_OWNER_EVIDENCE_PACKAGE.md)
- [docs/G2_R2_SETUP_PACKAGE.md](docs/G2_R2_SETUP_PACKAGE.md)

Defaults remain off: `storage.enabled=false`, `allow_real_market_persistence=false`.

## December 15, 2026 — Follow-up PR: deferred correctness + replay (partial)

**Branch:** `phase-03-deferred-correctness-replay` (post scoped merge of PR #4). Charter: [docs/PHASE3_DEFERRED.md](docs/PHASE3_DEFERRED.md).

| Gate | Status |
|---|---|
| A Origin boundary | Authorized capture origins; public `seal_and_register` closed; unauthorized origin rejected |
| B Publisher/worker durability | Same-publisher identity rebuild after post-manifest failure; `PartitionPublishError` preserves committed vs failed identities for tap accounting |
| C Decision-frame replay | Superseded by A–C completion section above |

No R2, real persistence, auth Webull, orders, or Phase 4 in this PR.

## December 15, 2026 — Phase 3 scoped merge (PR #4) + deferred follow-up

**SCOPED ACCEPT and owner-authorized merge of PR #4.** Independent review [comment 7749021035](https://github.com/heyronith/options/pull/4#issuecomment-7749021035) recommends merge as a **disabled synthetic storage development foundation only**, contingent on explicit owner acceptance of reduced scope. Owner authorized that scoped merge. **Full 3A–3D Phase 3 synthetic foundation acceptance remains open.**

### What this merge closes

- Synthetic storage modules (SQLite journal, local Parquet/manifests, AnalyticsTap, DuckDB, replay loader, runtime bridge) land on `main` with **defaults off**: `storage.enabled=false`, `allow_real_market_persistence=false`, R2 disabled, orders/live disabled.
- Useful increments accepted: no owner-loop catalog fsync; partitioned worker publish; payload seals; partial-overlap dedup; fresh-publisher manifest identity rebuild; event-envelope provenance reconstruction; bus isolation stand-ins.

### What this merge does **not** close

Documented in [docs/PHASE3_DEFERRED.md](docs/PHASE3_DEFERRED.md). Summary:

| Gate | Residual |
|---|---|
| Origin boundary | Arbitrary `trusted_synthetic`-labeled mappings still accepted; need actual real→synthetic relabel rejection |
| Worker/publisher durability | Same-publisher stale index after ambiguous post-manifest failure; partition success lost on later raise; tap batch-drop accounting |
| Decision-frame replay | Mandatory pre–Phase 4: identical synthetic snapshots for no-pair/reconnect/clock-fault/changed-candle; candle revision lineage; no invented metadata |

**Do not claim** complete rights-origin enforcement, durable worker accounting, or MarketRuntime snapshot equivalence. Latency samples remain diagnostic only.

### Follow-up

One bounded PR (`phase-03-deferred-correctness-replay`) implements A–C in `docs/PHASE3_DEFERRED.md` before Phase 4. No R2, real persistence, auth Webull, orders, or Phase 4 in that PR without separate authorization.

### Validation at merge head `ea673c2`

CI exact merge green; **194 passed**; storage/risk defaults asserted off. G1 open (`docs/G1_RIGHTS_INVESTIGATION.md`). G2 signup only.

## December 15, 2026 — Phase 3A–3D focused correctness (comment 7747913011)

**HOLD merge addressed on PR #4.** Independent re-review [comment 7747913011](https://github.com/heyronith/options/pull/4#issuecomment-7747913011) required focused correctness fixes (not another broad refactor).

| # | Defect | Fix |
|---|---|---|
| 1 | Partial-overlap rewrite of B; identity index after manifest crash | Dedup novel rows only; rebuild identity from committed manifests on open/retry; crash-between test |
| 2 | Decision-frame / snapshot-equivalence replay incomplete | **Deferred acceptance gate:** current replay is event-envelope export + `ProvenanceAwareEvent` reconstruction; full MarketRuntime snapshot equivalence before Phase 4. Bridge: candle revision/completeness, no history resend, gap_id on reconnect/clock fault |
| 3 | Relabelable PendingCapture; SQLite unbound payload | Frozen `MappingProxyType` material; reject non-synthetic labels; operational journal/state seals bound to kind/payload; catalog flush budgeted before Parquet; per-partition commit/fail counts |

### Deferred synthetic acceptance gate (explicit)

Superseded by scoped merge section above and [docs/PHASE3_DEFERRED.md](docs/PHASE3_DEFERRED.md).

### Validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

Observed: **194 passed**; scan passed. G1 open. No R2/real/auth/orders until owner authorization.

## December 15, 2026 — Phase 3A–3D re-review corrections (comment 7746973637)

**HOLD merge addressed on PR #4.** Independent re-review [comment 7746973637](https://github.com/heyronith/options/pull/4#issuecomment-7746973637) required remaining concrete defects within the existing architecture. Corrections pushed for re-review. No merge, R2, real persistence, auth, orders, or Phase 4.

| # | Defect | Correction |
|---|---|---|
| 1 | Catalog fsync on owner loop; mixed-batch publish; weak integration asserts | `PendingCapture` enqueue only; worker `seal_and_publish_partitioned`; tests assert `published_rows>0`, verified paths, baseline vs enabled p50/p95/p99 |
| 2 | Seal membership without payload bind; DuckDB LIMIT truncation | `allow_persist` recomputes seal from payload on market sinks; `seal_and_register` rejects non-synthetic; DuckDB validates every row before aggregate |
| 3 | Fabricated bridge fields; provenance stripped; candle lookahead | Bridge preserves nullables / source vs reobservation / candles; `ProvenanceAwareEvent`; candle `replay_available_ns >= end_ns` |
| 4 | Cross-batch identity conflict; journal identity; COMMIT→FAILED | Durable identity index; journal exact-identity reconcile + `JournalConflict`; never downgrade COMMITTED |
| 5 | Post-commit budget exceptions; weak free-space | `DurableCommitPressure` after durable commit; projected free-space + WAL headroom; catalog in staging reservation |

### Validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage python scripts/bench_storage_tap.py
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

Observed: **188 passed**; scan passed; probe `disabled`.

| Metric | Value |
|---|---:|
| Integrated publish p50/p95/p99 (n=500) | 18.9 / 30.1 / 37.7 ms |
| MarketRuntime baseline loop p50/p95/p99 | ~0.010 / ~0.017 / ~0.017 ms |
| MarketRuntime enabled loop p50/p95/p99 | ~0.30 / ~0.94 / ~0.94 ms |
| Persisted rows (integration asserts) | 64–97 verified |

G1 remains open.

## December 15, 2026 — Phase 3A–3D review corrections (comment 7746086878)

**HOLD merge addressed on PR #4.** Independent review [comment 7746086878](https://github.com/heyronith/options/pull/4#issuecomment-7746086878) required five targeted completions within the existing architecture. Corrections pushed to `phase-03-synthetic-storage` for re-review. No merge, R2, real persistence, auth, orders, or Phase 4.

| # | Finding | Correction |
|---|---|---|
| 1 | Weak rights / reusable tokens / SQLite bypass / DuckDB unfenced | Removed real-write unlock for 3A–3D; content-bound seals + durable `SyntheticCatalog`; reject real/unknown at every sink/read; typed `OperationalStateKey` only; DuckDB seal validation |
| 2 | Non-idempotent Parquet / no orphan recovery / unverified reads | Stable `batch_content_hash` keys; explicit Arrow schemas; checksum+schema verify; path safety; conflicting-hash reject; `cleanup_orphans`; crash/retry tests |
| 3 | Collapsed provenance / incomplete replay | `ReplayObservation` keeps full provenance; underlying+option+candle load; causality `request≤receipt≤available≤cutoff`; availability order + stable tie-break; bounded bus replay |
| 4 | No MarketRuntime bridge; enqueue-only latency | `RuntimeAnalyticsBridge` + `tests/test_storage_runtime_integration.py`; required `on_batch`; bounded gaps/shutdown; integrated loop + publish latency |
| 5 | Post-write budgets; ambiguous journal | Preventive `_reserve_write` (db+wal+shm); DuckDB `max_temp_directory_size`; durable ack before stand-in side effects; crash/restart journal tests |

### Validation commands and results

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage python scripts/bench_storage_tap.py
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

Observed: **178 passed**, 1 existing Paho TLS warning; scan passed. Integration test printed `integrated_loop_p50_ms≈0.41`, `integrated_loop_p95_ms≈1.25` (synthetic MarketRuntime + bridge + bus + slow worker).

### Latency (synthetic, n=500, local)

| Metric | Value (ms) |
|---|---:|
| baseline p50 / p95 / p99 | 0.000042 / 0.000125 / 0.000334 |
| enqueue-only p50 / p95 / p99 | 0.00275 / 0.004 / 0.0132 |
| integrated publish p50 / p95 / p99 | 13.27 / 16.45 / 16.83 |
| MarketRuntime integrated loop p50 / p95 | ~0.41 / ~1.25 |

Integrated publish = accepted enqueue start → Parquet publish complete (worker path). Loop metric from `tests/test_storage_runtime_integration.py` (measure + bridge + critical bus + slow worker). Not a production certification; synthetic only.

### G1 / non-goals unchanged

G1 remains open (`docs/G1_RIGHTS_INVESTIGATION.md`). No Cloudflare/R2, no real persistence, no authenticated Webull, no orders, no Phase 4, no merge without owner authorization after re-review.

## December 15, 2026 — Phase 3A–3D synthetic foundation implementation

**Implementation PR (synthetic foundation only).** Plan PR #3 merged at `b8a5a82` after acceptance [comment 7744776088](https://github.com/heyronith/options/pull/3#issuecomment-7744776088). Branch `phase-03-synthetic-storage` implements 3A–3D per approved [PHASE3_PLAN.md](PHASE3_PLAN.md).

### Ordered commits

| Subphase | Scope |
|---|---|
| 3A | Rights fence (default-deny), storage budgets, minimal SQLite operational journal |
| 3B | Versioned observation records, local Parquet publisher (`fsync`+atomic rename), commit manifests |
| 3C | `AnalyticsTap` nonblocking owner-loop enqueue; **not** an EventBus subscriber; isolation tests with risk/OMS stand-ins |
| 3D | DuckDB manifest-backed queries, replay loader through existing `EventBus`/`ReplayClock`, latency bench, config defaults, G1 public-docs investigation |

### Validation commands and results (pre-correction head `ca98d91`)

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv sync --extra dev --extra storage --locked
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python -m optionsbeta.market_data.probe
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage python scripts/bench_storage_tap.py
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

Observed: **177 passed**, 1 existing Paho TLS warning; probe `disabled`; storage defaults `enabled=false`, `allow_real_market_persistence=false`, `r2.enabled=false`; scan passed. Superseded by review-correction section above (178 passed).

### Latency baseline (synthetic tap, n=2000, local) — superseded

Enqueue-only baselines recorded at first submission; see correction section for integrated publish metrics.

### Dependencies

Optional extra `storage`: `pyarrow==21.0.0`, `duckdb==1.3.2` (ARM64 wheels). CI installs `--extra storage`.

### G1 rights (parallel investigation — not cleared)

Public-doc review in [docs/G1_RIGHTS_INVESTIGATION.md](docs/G1_RIGHTS_INVESTIGATION.md). OpenAPI non-display entitlements and ToS IPR language reviewed; **no affirmative retention/derived-use/cloud-archive grant** found. G1 remains open. Fence stays default-deny. No Webull contact. No real persistence.

### Explicitly not done / still gated

- No Cloudflare bucket, API credentials, or R2 network access (signup ≠ G2).
- No authenticated Webull sessions; no real market-data persistence.
- No orders, live trading, or Phase 4.
- Synthetic foundation ≠ real-persistence readiness.

### Next step

Independent re-review of corrected PR #4. Do not merge without owner authorization after review.

## December 15, 2026 — Phase 3 plan amended for review findings 1–5

**Plan only — no Phase 3 implementation or cloud provisioning.** Independent review [comment 7744351599](https://github.com/heyronith/options/pull/3#issuecomment-7744351599) accepted the architecture in principle and required targeted amendments. [PHASE3_PLAN.md](PHASE3_PLAN.md) revised on `phase-03-storage-plan` (`dd78baa`+).

| # | Finding | Plan response |
|---|---|---|
| 1 | EventBus fanout / hot-path coupling | Owner-loop nonblocking `AnalyticsTap` with independent queue + gap accounting; storage not a critical bus subscriber; separate operational journal lane (durable ack, fail-closed, never drop critical); isolation fault tests |
| 2 | Replay / provenance schema | Versioned source/request/receipt/available/cutoff, nullable provider as-of, session/generation/run/clock-domain, exact decimals, terms as-of, candle revision/availability; reobservation retained or loss encoded; replay by `available_ns` + stable tie-break |
| 3 | R2 non-atomic publish | Immutable keys, checksums, schema/footer verify, idempotent commit manifests (no raw globs), single publisher, orphan/duplicate recovery; local `fsync` + atomic rename |
| 4 | Disk / cost pressure | Byte caps for queues/batches/staging/cache/DuckDB spill/SQLite+WAL; free-space reserve; bounded drain; latency baselines; batching + official R2 price estimate before G2; ~$2/mo not a guarantee |
| 5 | Rights fence timing | Default-deny fence from **3A** on all sinks; trusted-synthetic fixture path; G1 docs may proceed now; G2-only synthetic R2 test separated from G1+G2 real persistence; dual completion bars |

Owner priorities recorded: minimal local storage, reliable historical replay, efficient cloud storage, complete isolation from the real-time trading pipeline. Cloudflare status: **account signup only** — no bucket, no API credentials; signup ≠ G2.

Await independent re-review. No implementation, bucket/credential creation, real persistence, orders, or merge until acceptance and explicit owner authorization.

## December 15, 2026 — Phase 3 plan submitted for independent review

**Plan only — no Phase 3 implementation.** After scoped Phase 2 merge (`3bcb4b3`, PR #2), published [PHASE3_PLAN.md](PHASE3_PLAN.md) on branch `phase-03-storage-plan` for independent review. Historical first draft; see amended section above for current plan.

### Plan contents (summary)

- Hybrid architecture: minimal local SQLite (operational) · compressed Parquet · private Cloudflare R2 · DuckDB research queries · async storage off the MarketRuntime hot path (later amended to analytics tap, not EventBus subscriber).
- Cumulative integration testing with Phase 0–2 core engine and Webull observational ingestion required on every Phase 3 PR.
- Subphases 3A–3D synthetic-only; 3E–3F rights- and subscription-gated (G1 retention/usage rights; G2 owner-approved R2/cost).
- ~$2/month cloud budget remains a planning estimate, not a guarantee.
- Explicit stop: no real market-data persistence (local or R2) until retention rights are established and recorded.

### Verified merged main (before planning branch)

Exact merge commit `3bcb4b3a3444e1a695cc8f2a9552098e8325ba6f`. Local checks on `main`: `uv lock --check`, `uv pip check`, **156 passed** (1 existing Paho TLS warning), probe `disabled`, offline/mock risk defaults intact, `scripts/scan.py` passed.

### Next step

Await independent review of [PHASE3_PLAN.md](PHASE3_PLAN.md). Do not implement storage modules, create cloud subscriptions, or persist real market data until review acceptance and explicit owner implementation authorization.

## December 15, 2026 — Phase 2 scoped completion and merge

**Scoped Phase 2 ACCEPT and owner-authorized merge.** Independent review [comment 7744231223](https://github.com/heyronith/options/pull/2#issuecomment-7744231223) accepted the observational ingestion foundation at `09df7ee83cecf139bd7dfb4e387e78ef8d239f40` (documentation delta only since approved `380b862`). Owner authorized scoped Phase 2 closure and merging PR #2. This is **not** live execution certification, broad-universe readiness, executable-fill validation, or order authorization.

### Scoped acceptance (what Phase 2 closes)

- Offline Webull-exclusive market-data ingestion (HTTP option snapshots, equity MQTT, discovery, candles, pacing/admission).
- Candidate observational decision policy: 2 s observation freshness, 1 s observation skew, ≤150 ms clock-uncertainty FUTURE bound; quote-change age/skew diagnostic-only.
- One authorized five-contract AAPL regular-session pilot meeting observational targets (124/124 availability, 620/620 slots, 122/124 candles, ~1.63 s recovery, zero unexplained reconnects/429s/clock faults).
- Strict quote-change baseline remains diagnostic and failing (~41% / ~11%); as-of/cache currency unresolved.

### Mandatory carry-forward gates (unresolved; block later claims)

These are **not** resolved by Phase 2 merge. They are mandatory gates for subsequent phases and any production-like use beyond the scoped observational foundation:

| Gate | Requirement |
|---|---|
| Data permissions / retention / derived use | Verify Webull (and any OPRA/non-display) storage, retention, and derived-use rights before any real market-data persistence (including private R2). Rights are deferred to a Phase 3 precondition — **not** marked resolved. |
| Historical BBO / as-of chain | No quote-based fill claims or executable historical evaluation without point-in-time bid/ask and as-of evidence. |
| Provider currency uncertainty | Observational pairs ≠ provider-confirmed market freshness; as-of remains unavailable. |
| Wider metadata / calendar / admission | December 18 AAPL monthly scope must be renewed; broader symbols/expirations need independent terms and admission validation. |
| Sustained market-data reliability | Single five-contract pilot is not sustained multi-session or multi-symbol production reliability. |
| Live risk monitoring | Production risk/monitoring remains gated; no live order path. |
| Cloud subscription | No Cloudflare/R2 (or other) subscription without explicit owner approval and cost verification (~$2/mo estimate is planning only). |

### Merge and next step

PR #2 merged under owner authorization (`3bcb4b3`). Default remains offline/mock; order submission and live mode stay disabled. Phase 3 implementation must not start until the comprehensive Phase 3 plan passes independent review. Synthetic-only storage/replay design may be planned; real market-data persistence remains blocked until retention rights are established.

## December 15, 2026 — candidate-policy production pilot + owner architecture decisions

**One owner-authorized read-only production pilot** under the candidate observational decision policy (`380b862` / implementation `480489f`). Independent review [comment 7744013959](https://github.com/heyronith/options/pull/2#issuecomment-7744013959) accepted offline work for this limited diagnostic and held Phase 2 merge. No automatic auth retry, no expansion, no orders, no merge, no Phase 3, no cloud subscription setup. Aggregate redacted results only; no raw books, tokens, credentials, or contract identifiers retained in Git.

### Host clock preflight (required before auth)

Unauthenticated public NTP (server−host convention; practical estimate only). Proceed rule: ≥2 credible low-delay (RTT ≤50 ms) samples with `|offset|+uncertainty ≤ 150 ms`. Timestamps not rewritten.

| When | Host | Offset | RTT | Unc | \|o\|+unc | Low-delay | Bound OK |
|---|---|---:|---:|---:|---:|---|---|
| Preflight | Google | +71.09 ms | 24.07 ms | ±17.04 ms | 88.13 | yes | yes |
| Preflight | Google | +71.35 ms | 20.87 ms | ±15.43 ms | 86.78 | yes | yes |
| Preflight | Google | +74.75 ms | 13.62 ms | ±11.81 ms | 86.56 | yes | yes |
| Preflight | Cloudflare | +81.14 ms | 21.77 ms | ±15.88 ms | 97.02 | yes | yes |
| Preflight | Cloudflare | +73.49 ms | 6.62 ms | ±8.31 ms | 81.80 | yes | yes |
| Preflight | Apple | +74.69 ms | 43.52 ms | ±26.76 ms | 101.45 | no | yes |
| Preflight | NIST | +87.84 ms | 62.05 ms | ±36.02 ms | 123.87 | no | yes |
| Post-run | Google | +74.62 ms | 15.39 ms | ±12.70 ms | 87.32 | yes | yes |
| Post-run | Google | +74.87 ms | 13.43 ms | ±11.71 ms | 86.58 | yes | yes |
| Post-run | Google | +74.67 ms | 13.67 ms | ±11.83 ms | 86.50 | yes | yes |
| Post-run | Cloudflare | +73.78 ms | 6.39 ms | ±8.19 ms | 81.98 | yes | yes |
| Post-run | Cloudflare | +73.39 ms | 6.22 ms | ±8.11 ms | 81.50 | yes | yes |
| Post-run | Apple | +78.89 ms | 54.04 ms | ±32.02 ms | 110.90 | no | yes |
| Post-run | NIST | +86.46 ms | 59.51 ms | ±34.76 ms | 121.21 | no | yes |

Credible low-delay bound-OK counts: **5** preflight, **5** post-run. `session_window` True. `max_clock_uncertainty_ns=150_000_000`. Host still lags public NTP by ~70–81 ms; the 150 ms bound is an experimental FUTURE reject ceiling, not measured clock correction.

### Command and authentication

Exact head before run: `380b8625dc8bf0c1edad8a2b1afacbe135d9ec20`. Draft PR #2 unmerged.

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python -m optionsbeta.market_data.probe \
  --authorize-read production --local-env --stock AAPL --regular-session --verify-in-app
```

Authentication: one `verification_pending` line, then `session_verified`. No second login attempt. Process wall ~254 s; exercise elapsed 178.403 s including 130.195 s pilot. Chicago wall clock around 11:37–11:41 CST on December 15, 2026.

### Protocol (unchanged scope)

35 isolated equity samples → screen 10 nearby Dec 18 AAPL monthly contracts → freeze five → 130 one-second pilot samples → controlled reconnect after sample 65. Candidate policy `observational_freshness_skew`. `measure()` dual-mode sampling. Provider-confirmed as-of unavailable; event-time baseline remains heuristic and is **not** the decision gate.

### Acceptance metrics (post-warmup excluding recovery; n=124 samples, 620 admitted slots)

| Metric | Observational (candidate gate) | Strict event-time baseline (diagnostic) | Target |
|---|---:|---:|---|
| Samples with any pair | 124/124 (**100%**) | 51/124 (**41.13%**) | ≥95% |
| Synchronized slots | 620/620 (**100%**) | 69/620 (**11.13%**) | ≥80% |
| Current candle samples | 122/124 (**98.39%**) | same candles | ≥95% |

| Recovery / continuity | Value | Target |
|---|---:|---|
| Reconnect → first observational pair | 1_631_121_166 ns (~1.631 s) | ≤20 s |
| Reconnect → first strict pair | 1_631_122_000 ns (~1.631 s) | ≤20 s |
| Unexplained reconnects | 0 (1 controlled only) | 0 |
| HTTP 429 / option request errors | 0 | 0 |
| `clock_discontinuity_breaks` | 0 | 0 |

Common and independent recovery exclusions both dropped **1** sample. Observational steady on the common recovery window matched the independent observational window (124/124, 620/620).

Full-run observational availability 129/130 (99.23%), slots 645/650 (99.23%); strict 54/130 (41.54%), slots 73/650 (11.23%). Longest empty observational run 1 sample (reconnect slot); strict longest empty 9.

### Pilot gates vs strict diagnostic gates

| Gate | `gates` (observational / pilot) | `strict_diagnostic_gates` |
|---|---|---|
| full_run | true | true |
| availability | **true** | false |
| synchronized | **true** | false |
| candles | true | true |
| recovery | true | true |
| connections | true | true |
| budget | true | true |

Runtime `status=exercise_observed`, `final_state=ready`. RTH session seen. Sustainable admission; metadata_qualified 232; staged admitted 5; excluded_capacity 0. Generations 2, gaps 1, overflows 0, paced True. Peak 62/240 option requests per rolling minute; 178 slots remaining at peak. `provider_valid_as_of=unavailable`, `event_time_baseline_is_heuristic=True`, `event_time_baseline_is_decision_gate=False`.

### Equity, stream, and batch diagnostics

Equity-only stage: connected 35/35, fresh 34/35 (29/30 post-warmup); candle tail p50 189. Screen returned 30/30, liquid 9/10, wide_or_thin 4. During option pilot: connected 129/130, fresh equity 129/130.

Stream journal aggregates: accepted 464, conflict 1, quality_block/recovered 1, controlled reconnect 1, network 1, status notices 3, invalidated 2, cancelled 1. Signed age p50 ~28.2 ms / p95 ~340.9 ms / max ~522.3 ms (includes negative leads within uncertainty: gen1 min −25.4 ms, gen2 min −22.0 ms). Delivery lag p50 ~0.30 ms. Gen2 start→first_book ~521 ms. No separate `future` reject counter appeared in this run’s stream counts (contrast prior dual-metric diagnostic with 174 future rejects under zero future tolerance).

| Batch / ingest | Count |
|---|---:|
| Source-change accepted | 443 |
| Unchanged reobservations | 202 |
| Duplicate receipts | 0 |
| Usable observational pairs at batch | 645/645 (100%) |
| Event-time baseline at batch | 235/645 (36.43%) |
| `not_event_time_baseline` after observational path | 410 |
| Stale ingest fraction | 0 |
| Obsolete rows | 0 |

| Distribution | n | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Observation age | 645 | 108 ms | 136 ms | 158 ms | 168 ms |
| Quote-change age | 645 | 1.481 s | 3.441 s | 4.851 s | 6.840 s |
| Observation skew | 645 | 86 ms | 281 ms | 369 ms | 482 ms |
| Quote-change skew | 645 | 1.243 s | 3.067 s | 4.664 s | 6.719 s |
| HTTP latency | 129 | 108 ms | 136 ms | 158 ms | 168 ms |

Sampled misses (strict decision slots): `not_event_time_baseline` 572, `disconnected` 5. Observational sampled pairs p50/p95/max = 5/5/5; strict sampled pairs p50/p95/max = 0/2/3.

### Interpretation

1. **Candidate observational acceptance targets were met** on this single authorized five-contract regular-session pilot: availability 100%, slots 100%, candles 98.39%, recovery ~1.63 s, zero unexplained reconnects/429s/clock faults.
2. **Strict event-time baseline still fails** (~41% / ~11% slots). Quiet reobservations (202) and quote-change ages (p50 ~1.5 s, p95 ~3.4 s) continue to explain most of the gap versus the diagnostic 2 s / 1 s quote-change heuristics.
3. Observational validity remains **not** provider-confirmed executable currency. As-of, cache behavior, retention/usage rights, and historical BBO coverage remain unresolved. Snapshot/READY under this policy are candidate observational gates only.
4. Passing this limited pilot is **not** automatic merge, broad production certification, order enablement, or Phase 3 start. Independent review of these results is required next.
5. No further authenticated session without a new explicit owner authorization.

### Owner-approved architectural decisions (subsequent phases; not implemented here)

Documented direction only. Subject to market-data rights verification and cost confirmation. **No cloud account/subscription setup and no Phase 3 implementation in this change.**

| Decision | Intent |
|---|---|
| Cumulative integration and production-like validation every phase | Each later phase must carry forward offline + (when authorized) production-like integration evidence; phase completion is not offline-only. |
| Cloudflare R2 for compressed historical Parquet | Private object storage for partitioned, compressed historical datasets; not on the quote/order hot path. |
| DuckDB for direct cloud dataset queries | Research/replay queries against R2 Parquet without requiring a full local historical copy. |
| Minimal local SQLite operational storage | Small authoritative operational journal (orders, capital, risk, system state); not a bulk market-data warehouse. |
| Asynchronous storage outside the execution path | Writers buffer off the hot path; never block risk/order handling on analytics I/O. |
| Estimated initial cloud budget ~$2/month | Planning estimate only — not a hard cost guarantee; re-verify before any subscription. |

See `ARCHITECTURE.md` §11 and `IMPLEMENTATION_PLAN.md` Phase 3 row / validation notes for the recorded design direction.

### Safeguards unchanged

Offline/mock defaults, both 5% caps, settled cash, no leverage, single long call/put, no overnight, disabled order submission/live mode. Webull exclusive. PR #2 remains draft and unmerged pending independent review of this pilot evidence.

## December 15, 2026 — candidate observational decision policy

**Owner-authorized simplified temporal policy revision.** No comprehensive calibration framework. Initial thresholds taken from existing production measurements (host lag ~80 ms with NTP uncertainty tens of ms → 150 ms clock-uncertainty bound; observation age/skew remain 2 s / 1 s). Quote-change age/skew demoted to diagnostic-only. No authenticated pilot in this commit — **owner approval requested** after independent offline/CI review.

### Candidate policy

| Parameter | Value | Role |
|---|---|---|
| Clock uncertainty tolerance | 150 ms | FUTURE reject only beyond this lead vs receipt/now |
| Observation freshness | 2 s | Candidate decision gate |
| Observation synchronization | 1 s | Candidate decision gate |
| Quote-change age | 2 s magnitudes retained | Diagnostic only |
| Quote-change skew | 1 s magnitudes retained | Diagnostic only |

Preserved: original source timestamps, monotonic provenance, ContinuityGuard owner-loop samples, receipt/HTTP paired-elapsed checks, transport/risk/credential safeguards. Explicit: observational validity ≠ provider-confirmed market freshness / as-of (still unavailable).

### Code changes

- `snapshot()` / READY status use observational gates; `strict_event_time_view` / `measure().event_time` retain original strict baseline for comparison.
- `pilot_gates` accept on observational post-warmup + observational recovery; `strict_diagnostic_gates` reported separately.
- Ingest FUTURE uses `max_clock_uncertainty_ns` (default 150 ms) across MQTT decode, depth, equity stream, and `put_quote`.

### Offline validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv pip check
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked pytest -q
```

Observed: lock and pip check passed; **156 passed**, 1 existing Paho TLS warning; probe disabled; offline/risk defaults safe; `scripts/scan.py` passed. Push CI and PR CI passed on `480489f`.

### Requested next step (executed under separate owner authorization)

One owner-authorized read-only regular-session five-contract pilot under this candidate policy was run after independent offline acceptance; results are in the section **candidate-policy production pilot + owner architecture decisions** above. No merge, orders, expansion, or Phase 3 without further authorization.

## December 15, 2026 — dual-metric regular-session diagnostic (`bd09b6d` / `04a23ea`)

**One owner-authorized read-only production diagnostic only.** Independent review [comment 7743347141](https://github.com/heyronith/options/pull/2#issuecomment-7743347141) accepted offline corrections for this limited pilot and held Phase 2 merge. No automatic auth retry, no expansion, no orders, no merge, no Phase 3. Aggregate redacted results only; no raw books, tokens or credentials retained in Git.

### Preconditions

- Exact head before run: `bd09b6db2f7c7ae3bc4da09f31e1214cec709bf8` (implementation `04a23ea`). Draft PR #2 unmerged.
- Host clock vs public NTP immediately before launch (offset ≈ server−host convention via client NTP math; practical estimate only): Google about +81 ms (RTT ~22 ms, unc ±16 ms), Apple +78 ms, Cloudflare +84 ms. Session window open. Timestamps not rewritten; no future-tolerance change.
- Command (owner present for one in-app approval):

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python -m optionsbeta.market_data.probe \
  --authorize-read production --local-env --stock AAPL --regular-session --verify-in-app
```

- Authentication: one `verification_pending` line, then `session_verified`. No second login attempt. Wall time ~254 s process; exercise elapsed 178.521 s including 130.207 s pilot.

### Protocol (unchanged scope)

35 isolated equity samples → screen 10 nearby Dec 18 AAPL monthly contracts → freeze five → 130 one-second pilot samples → controlled reconnect after sample 65. `measure()` dual-mode sampling. Provider-confirmed as-of unavailable; event-time baseline remains heuristic.

### Dual-metric results (post-warmup excluding recovery; n=124 samples, 620 admitted slots)

| Metric | Observational | Strict event-time baseline | Target |
|---|---:|---:|---|
| Samples with any pair | 74/124 (**59.68%**) | 36/124 (**29.03%**) | ≥95% |
| Synchronized slots | 363/620 (**58.55%**) | 61/620 (**9.84%**) | ≥80% |
| Current candle samples | 122/124 (**98.39%**) | same candles | ≥95% |

Common and independent recovery exclusions both dropped **1** sample (`recovery_slots_excluded` = `observational_recovery_slots_excluded` = 1). Observational steady on the common window matched the independent observational window at these counts.

| Recovery | Observational | Strict |
|---|---:|---:|
| Reconnect → first pair (ns) | 1_638_329_083 (~1.638 s) | 1_638_374_333 (~1.638 s) |

Full-run observational availability 77/130 (59.23%), slots 378/650 (58.15%); strict 36/130 (27.69%), slots 61/650 (9.38%). Longest empty observational run 4 samples; strict 8 (steady) / 10 (full).

### Gates (strict production acceptance still uses event-time baseline)

`full_run` True · `availability` False · `synchronized` False · `candles` True · `recovery` True · `connections` True · `budget` True. Runtime `status=incomplete`, `final_state=degraded`. RTH session seen. Sustainable admission; qualified metadata 232; staged admitted 5; excluded_capacity 0. Generations 2, gaps 1, overflows 0, paced True. Peak 162/240 option requests per rolling minute. `clock_discontinuity_breaks=0`. `provider_valid_as_of=unavailable`, `event_time_baseline_is_heuristic=True`.

### Source-change vs quiet reobservation and ages

| Batch outcomes (option HTTP) | Count |
|---|---:|
| Accepted (source-change / new ingest) | 449 |
| Unchanged reobservations | 186 |
| Duplicate receipts | 0 |
| Usable observational pairs at batch | 384/635 (60.47%) |
| Event-time baseline at batch | 156/635 (24.57%) |
| `no_stock` at batch | 251 |
| `not_event_time_baseline` after observational OK | 228 |
| Incomplete batches | 133 |
| Stale ingest fraction | 0 |

| Distribution | n | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Observation age (ns) | 635 | 104 ms | 130 ms | 146 ms | 212 ms |
| Quote-change age (ns) | 635 | 1.495 s | 3.092 s | 4.605 s | 6.173 s |
| Observation skew (ns) | 384 | 92 ms | 318 ms | 384 ms | 508 ms |
| Quote-change skew (ns) | 384 | 1.169 s | 2.760 s | 4.172 s | 5.266 s |
| HTTP latency (ns) | 322 | 104 ms | 130 ms | 146 ms | 213 ms |

Sampled misses (decision slots lacking strict view): `no_stock` 260, `not_event_time_baseline` 317, `observation_skew` 7, `disconnected` 5. Stream journal aggregates: accepted 287, future 174, quality_block/recovered 97, controlled reconnect 1, status notices 3. Equity-only stage: connected 35/35, fresh 23/35 (19/30 post-warmup); screen returned 30/30, liquid 9/10, wide_or_thin 4.

### Isolation (both diagnostic targets failed — no automatic repeat)

1. **Observational shortfall** is dominated by missing fresh stock at sample time (`no_stock`), not observation skew. Fresh equity samples were only 77/130. MQTT `future` rejects (174) remain material with an ~80 ms host lag estimate; delivery lag p50 ~0.26 ms.
2. **Strict shortfall** is largely quiet/unchanged books: 186 reobservations, quote-change age p50 already ~1.5 s and p95 ~3.1 s against a 2 s heuristic, and quote-change skew p50 ~1.17 s against a 1 s heuristic. After observational OK, 228 batch rows still failed event-time baseline.
3. Observational coverage (~60%) exceeds strict (~29% / ~10% slots) but **does not** meet the 95%/80% diagnostic targets. HTTP success and observational pairs are **not** validated executable currency; as-of remains unknown.
4. Recovery, candles, pacing/quota and controlled reconnect behaved as designed. Failure is coverage currency under the revised clocks, not reconnect plumbing.
5. **No further authenticated session** without a new explicit owner authorization. If a follow-up is authorized, prioritize host-clock tighter sync and stock-stream continuity analysis before any policy change. An owner-approved execution-validity policy discussion is only warranted after observational targets are credible; they are not, on this evidence.

### Safeguards unchanged

Offline/mock defaults, both 5% caps, settled cash, no leverage, single long call/put, no overnight, disabled order submission/live mode. Webull exclusive. PR #2 remains draft.

## December 15, 2026 — targeted measurement/continuity corrections (comment 7742907933)

**HOLD diagnostic launch.** Fixed production-critical defects from [comment 7742907933](https://github.com/heyronith/options/pull/2#issuecomment-7742907933) without architectural redesign. No authenticated retest, merge, orders, or Phase 3.

### Corrections

| Defect | Fix |
|---|---|
| Atomic sampling | `MarketRuntime.measure()` captures one paired UTC/mono cutoff and evaluates both modes for all symbols without external equality gates. Public `snapshot`/`observational_view` keep current-only cutoff contract. Validation and reconnect watcher use `measure()`. |
| Continuity misuse | ContinuityGuard observes owner-loop current samples only. MQTT receipt→processing uses independent `paired_elapsed_ok`. Queued older receipts no longer look like wall reversal. |
| Clock fault fencing | Fault invalidates state, resets continuity, sets transport failure, revokes in-flight polls, and forces controlled reconnect (or fail-closed). Pre-fault books cannot resurrect without recovery. |
| Mono provenance | Real `webull.http` / `webull.mqtt` observations require paired monotonic stamps; no silent UTC-only fallback. |
| Recovery windows | Common/strict recovery window retained for comparable dual metrics; independent observational recovery slots/window also reported with documented denominators. Source-change vs reobservation aggregates included. |

### Offline validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv pip check
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked pytest -q
```

Observed: lock and pip check passed; **155 passed**, 1 existing Paho TLS warning; probe disabled; offline/risk defaults safe; `scripts/scan.py` passed. Push CI and PR CI passed on `04a23ea`. Regressions: advancing-on-every-read clock (external cutoff fails, `measure` works; strict ⊆ observational), interleaved older receipt after owner sample, wall jump fault + no pre-fault resurrection.

## December 15, 2026 — temporal review corrections (comment 7742303027)

**HOLD for independent re-review on PR #2.** Implemented the five findings from [comment 7742303027](https://github.com/heyronith/options/pull/2#issuecomment-7742303027) against head `d234c21` plus this correction commit. No authenticated retest, merge, orders, or Phase 3.

### Corrections

| Finding | Correction |
|---|---|
| (1) `Observation.retrieval_ns` NameError | Import aliased `retrieval_ns`; property regression covers request-start age |
| (2) Monotonic / discontinuity guard | Paired UTC+mono samples on HTTP attempt and MQTT receipt; mono age/RTT; `ContinuityGuard` invalidates generation on discontinuity; replay-clock regressions |
| (3) Same-session stamps | `same_session(now, *stamps)` requires current RTH session for quote-change and retrieval stamps; prior-session quiet HTTP books fail observational pairing |
| (4) Observational runtime guards | `observational_view` shares transport/admission/generation/session fences with `snapshot`; validation samples both at one atomic cutoff; recovery times reported independently |
| (5) Provenance / labeling | Real HTTP options require request timestamps; MQTT rejects request stamps; reobservation HTTP-only (synthetic fixtures exercise equivalent); `event_time_baseline_is_heuristic=True`; `provider_valid_as_of=unavailable`; no invented as-of |

Also: `_complete_books` / `_select` / `equity()` pass `now_mono_ns` so mono-stamped MQTT books remain selectable.

### Next production diagnostic (prepared; not run)

Objective: establish whether Webull provides sufficiently reliable data for the intended live architecture—not merely pass prior timestamp gates.

Protocol (owner-authorized only; identical five-contract staged pilot):

1. Host clock verified near ±10 ms before start; leave timestamps unchanged.
2. Same command path as prior pilots: production read-only probe, AAPL, regular session, staged five-contract universe, 130 samples, controlled reconnect after sample 65.
3. Report independently at each sample cutoff:
   - observational availability / synchronized slots (`observational_*` fields)
   - strict event-time baseline availability / slots (`snapshot` / `event_time_baseline_*`)
   - reobservation vs accepted source-change counts, observation ages, quote-change ages, skews, HTTP latency, quota peak
   - `reconnect_to_first_observed_pair_ns` vs `reconnect_to_first_pair_ns`
   - `post_warmup_excluding_recovery` vs `observational_post_warmup_excluding_recovery`
4. Interpret: if observational passes and strict fails, discuss evidence-based execution data-quality policy with owner—do not silently relax gates or claim validated executable currency from HTTP success. Provider-confirmed as-of remains unknown.

No authenticated run until the owner explicitly authorizes that diagnostic after this offline correction is independently reviewed.

### Offline validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv pip check
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python -m optionsbeta.market_data.probe
.venv/bin/python scripts/scan.py
```

Observed: lock and pip check passed; **152 passed**, 1 existing Paho TLS warning; probe `{"status": "disabled"}`; offline/mock/risk assertions passed; `scripts/scan.py` and `.env` ignore check passed. Push CI `49595167982` and PR CI `49595186703` both passed on `a3ff483`.

## December 15, 2026 — temporal validity model (Webull-exclusive)

**Offline implementation on `phase-02-market-data` after independent design review [comment 7741717861](https://github.com/heyronith/options/pull/2#issuecomment-7741717861).** No authenticated retest, merge, orders, Phase 3, or provider change. Owner retains Webull exclusively.

### Finding

Prior gates treated Webull option `quote_time` (last BBO change) as observation freshness and required stock MQTT event time ≈ option `quote_time` within 1 s. Quiet books and non-coincident quote changes were misclassified. Successful HTTP retrieval does not prove provider-confirmed as-of currency; as-of remains unavailable for option snapshots.

### Decision and tradeoffs

| Approach | Outcome |
|---|---|
| Keep quote-time age/skew as sole freshness/sync gates | Rejected: conflates change time with retrieval |
| Add paid OPRA stream / alternate provider | Rejected by owner: Webull exclusive |
| Amended temporal model | Accepted: separate clocks; dual metrics; trading gates on strict event-time baseline heuristic |

Implemented:

- Observation freshness from HTTP **request start** (after quota wait), else stream **receipt**. Never `available_ns`.
- HTTP reobservation of unchanged BBO+`quote_time` refreshes request/receipt only; source timestamps preserved; suppression/conflict/future/obsolete rules retained; MQTT retransmission stays duplicate.
- Observational sync vs strict event-time baseline metrics both reported. `snapshot()` / trading readiness require the event-time baseline heuristic. Pilot gates remain on that coverage; observational coverage is not production acceptance.
- Equity HTTP depth recovery may use older quote-change as identity context only; subsequent MQTT liveness still required.
- Cursor rules under `.cursor/rules/` encode AGENTS.md plus temporal validity.

### Validation (superseded by review-corrections section above)

Earlier offline result on `d234c21`: **143 passed**, 1 existing Paho TLS warning.

### Remaining blockers

- No owner-authorized production retest under the amended model.
- Entitlements, retention/derived-use rights, and historical BBO/as-of chain remain unresolved.
- Await independent technical review of review corrections before merge or Phase 3.
- Numeric 2 s / 1 s budgets unchanged in magnitude but not semantically equivalent to prior pilot gates.

## December 15, 2026 — corrected-clock repeat and suitability decision

**Stop the pilot. The tested Webull equity MQTT and option snapshot configuration is unsuitable for the intended short-horizon system under the approved limits.** Equity availability recovered. Option availability and pair synchronization failed again. No further repetitive runs, scaling, trading, merge or Phase 3. See the [independent diagnostic review](https://github.com/heyronith/options/pull/2#issuecomment-7739885497).

### Time verification

The owner refreshed macOS automatic time. The Mac still lagged roughly 58 ms (Google +58.91 ms, RTT 18.99 ms, uncertainty ±9.59 ms, NIST +57.74 ms, RTT 34.77 ms, ±18.00 ms). The owner then ran a one-time system synchronization. No application time corrections, timestamp rewriting or future tolerance. Offsets below are server minus host, in ms. These are unauthenticated public NTP checks. Each round checked reply mode, synchronization, stratum, origin and server timestamps, and local clock continuity. Estimated uncertainty includes half network delay, upstream root distance and local timing allowance. These practical estimates cannot certify UTC accuracy. Path asymmetry can dominate higher-RTT readings.

| Chicago time | Server | Offset ms | RTT ms | Estimated uncertainty ms |
|---|---|---:|---:|---:|
| 09:25:24 | Google | −0.16 | 17.96 | ±9.07 |
| 09:25:31 | Google | +0.10 | 18.58 | ±9.37 |
| 09:25:37 | Google | +0.12 | 19.05 | ±9.65 |
| 09:25:48 | Google | −0.05 | 18.81 | ±9.50 |
| 09:25:48 | Apple | −0.18 | 47.75 | ±24.11 |
| 09:25:48 | Cloudflare | −1.04 | 7.02 | ±16.22 |
| 09:25:48 | NIST | +0.84 | 52.00 | ±26.05 |
| 09:26:16 | Google, warmup | −0.58 | 18.44 | ±9.30 |
| 09:27:56 | Google, in run | −2.25 | 18.22 | ±9.25 |
| 09:30:06 | Google, in run | −3.61 | 19.36 | ±9.78 |
| 09:30:06 | NIST, in run | −4.76 | 33.45 | ±17.34 |
| 09:30:06 | Cloudflare, in run | −4.73 | 7.11 | ±16.15 |

Multiple low-delay intervals fit within ±10 ms before the pilot. Other individual checks were less precise, including round trips above one second. Near the end, all four point estimates (including Meta at −3.61 ms) were within 5 ms of zero but uncertainties no longer proved a strict 10 ms bound. The last check was approximately 11 seconds before shutdown. Automatic approval review declined a separate post-run NTP check under the instruction to stop testing after failure. No workaround or further attempt.

### Identical protocol, one verified session

Ran the same regular-session command documented below on clean, independently inspected `f9a6710dd9ffbd3f831f7ed1b19920d6ef3a8ad3`, from 09:27:19 to 09:30:16 Chicago. No retry. Unchanged 2 s book age, 1 s source skew, zero future tolerance, 35 isolated stock samples, three screens of ten nearby December 18 AAPL monthly contracts, five frozen selections, 130 pilot samples, one controlled reconnect after sample 65. Same selection procedure, with no retained identifiers to prove identical individual contracts across runs. The stages took 177.092 s including 130.190 s in the pilot. All 30 screening rows returned and ten of 232 qualified contracts passed the screen. No expansion. The exercise completed and ended momentarily ready. That status does not imply reliable coverage.

| Approved gate | Previous | Corrected clock | Result |
|---|---:|---:|---|
| ≥95% evaluated samples with a fresh pair | 35.48% | 48/121 (39.67%) | Fail |
| ≥80% synchronized slots | 11.13% | 71/605 (11.74%) | Fail |
| ≥95% current candle availability | 97.58% | 119/121 (98.35%) | Pass |
| Recovery ≤20 s | 1.679 s | 4.655 s | Pass |
| No unexplained reconnects | 0 | 0 | Pass |
| Pacing and quota | 156/240 | 62/240 peak per rolling minute | Pass |

| Samples | Any usable pair | Fresh slots | Current candles | Longest available / empty runs |
|---|---:|---:|---:|---:|
| First 65 | 17/65 | 21/325 | 64/65 | 3 / 12 |
| Last 65 | 31/65 | 50/325 | 63/65 | 4 / 7 |
| Full | 48/130 (36.92%) | 71/650 (10.92%) | 127/130 (97.69%) | 4 / 12 |
| Recovery only | 0/4 | 0/20 | 3/4 | 0 / 4 |
| Excluding first five and recovery | 48/121 | 71/605 | 119/121 | 4 / 12 |

- Isolated stock was fresh and connected with candles on 35/35 samples, including 30/30 after warmup. Accepted all 91 messages. Candle tail was 57. Across the session, 465 accepted (293 then 172), zero future rejections versus 180/483 previously. Three zero-drop notices, one controlled interruption, one shutdown cancellation and two lifecycle invalidations. No quality blocks, overflow, unexplained reconnect or other stream rejection. MQTT queue peak one. Signed age ranged from +51.222 to +529.114 ms, with median +105.374 ms versus +13.799 ms previously. Fresh equity and connectivity on 129/130 option samples. Reconnect immediately blocked state. Two generations, one closed gap, first new equity book 526 ms after second generation start. Recovery was measured to the first synchronized pair. Full pilot candle tail p50/p95/p99/max 59/60/60/60 and usable pair count 0/2/4/4.
- Of 650 sampled slots, 372 lacked a current option, 202 exceeded source skew and five were disconnected. No missing-stock misses while connected. All 645 requested pilot rows returned with no obsolete discards. Of those, 166 (25.74%) were stale, 431 accepted and 48 duplicates. A further 233 failed skew, leaving 246 (38.14%) usable at response processing. A pair can age out before a one-second sample. Of 129 five-symbol batches, 127 had incomplete usable coverage. Zero option request errors or throttles. There were 132 calls including screening, with 178 slots of local headroom at peak. No reported discovery, candle or stream failure.

| Distribution, ms | n | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| MQTT signed age | 465 | 105.374 | 388.579 | 500.499 | 529.114 |
| Callback delivery | 465 | 0.362 | 0.479 | 0.761 | 17.587 |
| Screen option age | 30 | 1882.925 | 3233.017 | 3266.017 | 3266.017 |
| Pilot HTTP | 129 | 112.639 | 170.650 | 369.645 | 387.365 |
| Quota wait | 129 | 0.000417 | 0.000541 | 0.000667 | 141.524 |
| Processing | 129 | 0.400 | 0.576 | 0.669 | 1.112 |
| Option age at receipt | 645 | 1576.327 | 3086.453 | 3986.569 | 5524.480 |
| Equity age at usable pair | 246 | 372.171 | 671.365 | 779.723 | 780.506 |
| Absolute source skew | 645 | 1232 | 2730 | 3607 | 5208 |

### Implications

Clock correction coincided with removal of the equity rejection problem. It did not fix the decision-data gap. The local clock cancels in a comparison of two source timestamps. [Webull quote_time](https://developer.webull.com/apis/docs/reference/option-snapshot/) records the last bid/ask update. HTTP latency measures a separate interval. Repeated polling cannot force a new book. A current snapshot can legitimately describe an unchanged older quote. These aggregates cannot distinguish that case from caching or delivery delay. No backlog was observed at batch completion. Even counting every skew-only miss as usable would yield only 273/650 full-run slots (42%) with the observed books. This diagnostic upper bound leaves the original gate unchanged.

Do not rely on this path for short-horizon decisions, continuous position monitoring or fill simulation. The evidence supports the narrow equity/candle research path and limited option observation, subject to permissions. It does not prove universal Webull infeasibility or represent all series and sessions. [OpenAPI entitlement requirements](https://developer.webull.com/apis/docs/market-data-api/faq/) and the account's actual product, cache behavior, retention rights, historical executable quotes and as-of chain coverage remain separate questions. Before any redesign, obtain written provider clarification and independent review. Narrowing the research objective or evaluating an entitled streaming option feed and costs requires owner direction. Any future multi-symbol proposal also needs per-symbol liveness checks and bounded handling of implausibly future rejection watermarks. No provider change, purchase, persistence of raw data, orders, merge or Phase 3.

## December 15, 2026 — isolated AAPL and fixed five-contract production pilot

**HOLD. No expansion.** Read the [production failure review](https://github.com/heyronith/options/pull/2#issuecomment-7739187215). Changes in `1743801` separate instrument defects from socket failure. `6771dbe3ff9d8df7435f0584cd4050fc2f0f5653` was the clean production test head. Both [push](https://github.com/heyronith/options/actions/runs/49571082003) and [PR](https://github.com/heyronith/options/actions/runs/49571097531) CI passed. The owner approved these pilot thresholds before the run. No trading, subscription, credential storage, raw capture or Phase 3 actions.

### Protocol and decision

The first authorized launch ended without a usable report. The local output reader treated combined output as a single JSON document and discarded it. Its authentication outcome and any measurements are unknown. The owner reported approving that prompt and explicitly authorized one additional challenge. Reading individual redacted status lines resolved the reporting issue. No automatic login retries. One verified in-memory session covered all measured stages using the same SDK and budgets via `.venv/bin/python -m optionsbeta.market_data.probe --authorize-read production --local-env --stock AAPL --regular-session --verify-in-app`. No further login authorized.

The measured session ran about 09:12–09:15 Chicago time. Duration was 178.589 s from exercise start to shutdown, including isolation and screening, with 130.196 s in the option pilot. The controller finished all 130 samples and reported incomplete with a degraded final state. Only aggregate diagnostics are retained. The gate calculation and its boundary tests were added after the run and checked against its aggregates. They have no execution or scaling authority.

| Approved gate | Measured | Decision |
|---|---:|---|
| At least one fresh pair in ≥95% of evaluated samples | 44/124 (35.48%) | Fail |
| ≥80% synchronized contract slots | 69/620 (11.13%) | Fail |
| Current candle tail in ≥95% of evaluated samples | 121/124 (97.58%) | Pass |
| Controlled recovery within 20 s | 1.679146 s to first fresh pair | Pass |
| No unexplained reconnects | Two generations, one controlled gap | Pass |
| Pacing and quota | Peak 156/240 option starts per 60 s, 84 spare | Pass |

| One-second samples | Any pair | Synchronized slots | Current candle tail | Longest run with / without a pair | Candle count p50 / p95 / p99 / max |
|---|---:|---:|---:|---:|---|
| First 65 | 23/65 | 32/325 | 64/65 | 6 / 9 | 43 / 43 / 43 / 43 |
| Last 65 | 21/65 | 37/325 | 62/65 | 3 / 5 | 44 / 44 / 44 / 44 |
| Full pilot | 44/130 (33.85%) | 69/650 (10.62%) | 126/130 (96.92%) | 6 / 9 | 43 / 44 / 44 / 44 |
| Recovery interval alone | 0/1 | 0/5 | 0/1 | 0 / 1 | 0 / 0 / 0 / 0 |
| Excluding five warmup samples and recovery | 44/124 | 69/620 | 121/124 | 6 / 8 | 43 / 44 / 44 / 44 |

One sample landed in the measured outage. The outage duration comes from a monotonic observer, independently of the sample count. The controller immediately blocked views on disconnect. The first generation closed after 113.540 s, including isolation, contract discovery and screening. The second started after about 1 s of backoff. Connection / subscription / depth recovery / first accepted book occurred at 234 / 371 / 633 / 1282 ms in generation one and 221 / 339 / 560 / 560 ms in generation two, relative to each start. The second generation lasted 64.096 s until controlled shutdown. Counts of available pairs per full-run sample at p50 / p95 / p99 / max were 0 / 2 / 4 / 4.

### Attribution

- Equity and depth first, with no option requests. Connected 35/35 samples, fresh 26/35 and 24/30 after warmup. Candle tail available 34/35, maximum 42. First 96 messages yielded 57 accepted and 39 future-dated, 21 suppression and 20 recovery transitions, one status notice. Signed ages ranged from −68.406 to 385.164 ms. Median was 10.257 ms and p95 was 254.741 ms. Delivery lag p50 / p95 / p99 / max was 0.274 / 0.532 / 110.126 / 110.126 ms.
- Screened ten nearby strikes from 232 metadata-qualified December 18 AAPL monthly contracts. Three budgeted batches returned all 30 rows. Three observations were wide or thin. Nine contracts met the two-sided size ≥5 and spread ≤10% of ask rule on at least two screens. Selected five by qualifying count, relative spread and depth, without ranking by timestamp. No screening quote seeded decision state. Screen age p50 / p95 / p99 / max was 1357.377 / 2269.124 / 2604.239 / 2604.239 ms.
- Across the session, 483 equity messages yielded 303 accepted and **180 future-dated (37.27%)**. This was the only observed equity rejection category. Generation one recorded 189 accepted, 124 future, 67 blocks, 67 local recoveries and two zero-drop status notices. Generation two recorded 114 accepted, 56 future, 40 blocks, 40 recoveries and one zero-drop notice. Minimum / maximum signed age by generation was −68.406 / 401.558 ms and −31.117 / 445.424 ms. The sole network event was the controlled receive interruption. Two invalidations correspond to the drill and final cancellation. No unknown disconnects, overflows, reported drops, identity errors, decode failures or final discovery/stream/bar errors. MQTT queue peak was one. The earlier generic failure cannot be reconstructed retrospectively.
- During the option pilot the transport was connected in 129/130 samples, but equity was fresh in only 74/130. Of 650 sampled slots, 69 had pairs. The 581 misses comprised 275 without usable stock, 163 without a current option, 138 above one-second skew and five disconnected. These are mutually exclusive first-failing checks at sample time.
- 320 option calls including the three screening calls. Pilot only: 317 attempts, one cancellation on shutdown, 316 batch reports, 157 multi-symbol received batches. No 429 or other option HTTP failures. The 316 reports comprised 252 incomplete, one obsolete and 63 complete. All 593 requested observations in those reports returned. Two obsolete rows were fenced, leaving 591 current-generation receipts (99.66%). State outcomes were 452 accepted, 45 duplicates, 94 stale (15.91% of 591). Of 497 accepted or duplicate observations, 160 lacked a usable stock, 148 exceeded skew and 189 were usable at processing (31.87% of 593). This is separate from sampled availability.

| Distribution (ms except backlog) | n | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| MQTT signed receipt age | 483 | 13.799 | 278.348 | 385.164 | 445.424 |
| MQTT callback to loop | 483 | 0.301 | 0.585 | 5.428 | 110.126 |
| Pilot HTTP attempt including cancellation | 317 | 108.036 | 230.960 | 367.020 | 470.996 |
| Budget wait | 317 | 0.000417 | 143.106 | 148.467 | 152.114 |
| Processing | 316 | 0.189 | 0.394 | 0.455 | 0.543 |
| Due symbols | 316 | 0 | 2 | 3 | 4 |
| Option BBO age at receipt | 591 | 1345.117 | 2380.838 | 3192.884 | 4095.487 |
| Stock age at usable pair | 189 | 327.482 | 616.910 | 721.920 | 758.412 |
| Absolute source skew when fresh stock available, including stale options | 403 | 1049 | 2254 | 2920 | 3621 |

### Clock and provider limitations

[Webull's stream specification](https://developer.webull.com/apis/docs/market-data-api/data-streaming-api/) defines the Basic message timestamp and quote levels. SDK 3.1.3 BasicResult converts the integer from milliseconds. Its age is not one-way network latency. [Option quote_time](https://developer.webull.com/apis/docs/reference/option-snapshot/) records the last bid/ask update. Repeating an unchanged book cannot make it newer. All two-second age, one-second skew and zero future tolerance limits remain intact.

Immediately after the run, read-only `sntp -t 4 -n 3 time.apple.com` gave +82.864 ±46.988 ms. Three independent NTP exchanges to Apple time servers gave server-minus-host estimates of +82.982, +82.486 and +83.494 ms with round trips 48.285, 44.302 and 46.491 ms. These unauthenticated post-run checks suggest the Mac lagged enough to explain the apparent future stamps. They cannot establish the exact offset during the run or justify timestamp corrections. The clock was not changed. Source-to-source skew is independent of a common local clock offset, although clock errors can influence which books were available. No claim of permanent provider infeasibility. First verify host synchronization, then seek separate authorization for another same-size test. If skew persists, evaluate whether to restrict research to contemporaneously synchronized observations or stop the Webull-only pilot. No scaling or relaxed limits.

[OpenAPI permissions](https://developer.webull.com/apis/docs/market-data-api/faq/) remain distinct from actual read access. No verified account-specific retention grant, historical bid/ask service or as-of chain query. [Ticks](https://developer.webull.com/apis/docs/reference/option-tick/) are trade prints. Keep raw collection and historical fill evaluation disabled. No merge or Phase 3.

The production head passed 136 offline tests. After adding offline threshold checks the locked suite passed 137 tests, one existing Paho TLS warning. Ran `uv sync --extra dev --locked --python 3.12.13`, `uv lock --check --python 3.12.13`, `uv pip check`, `uv run --locked pytest -q`, disabled probe and risk assertions, diff checks and `.venv/bin/python scripts/scan.py`. New tests cover bounded redacted diagnostics, local suppression and recovery, snapshot conflicts, delayed messages, depth retries, identity failures, obsolete response counts, staged liquidity screening, threshold boundaries and failure to qualify.

## December 15, 2026 regular-session production exercise

**Production gate failed.** The owner requested an early start around 08:44 Chicago time and the redundant 09:00 automation was deleted. The clean checkout and draft PR matched `dc67de5f01b04fdde41cd575e96eb25c1b8fdd75`. Both CI runs passed. Verified Python 3.12.13, SDK 3.1.3 and the offline risk assertions. One owner-approved in-memory Webull session ran `.venv/bin/python -m optionsbeta.market_data.probe --authorize-read production --local-env --stock AAPL --regular-session --verify-in-app`. No repeat login, order operations or raw data retention.

All 130 samples completed in 130.156 seconds including shutdown. The probe returned incomplete and the final runtime state was degraded. The RTH session marker was observed. Discovery qualified 232 contracts, admitted up to 57 and excluded 175 for capacity. The admission model reported sustainable, but the stream did not sustain coverage.

| Samples | Any fresh pair | Synchronized pairs / admitted slots | Longest run with / without pairs | Current candle samples | Candle count p50 / p95 / p99 / max |
|---|---:|---:|---:|---:|---:|
| First 65 | 1/65 (1.54%) | 6/2,679 (0.224%) | 1 / 46 | 1 | 0 / 0 / 16 / 16 |
| Last 65 | 0/65 | 0/3,705 | 0 / 65 | 0 | 0 / 0 / 0 / 0 |
| Overall | 1/130 (0.77%) | 6/6,384 (0.094%) | 1 / 111 | 1 | 0 / 0 / 0 / 16 |

Fresh pair counts per sample were 0 at p50, p95 and p99 with a maximum of 6. Nine stream generations and two closed gaps were recorded. The last stream error was `malformed`. The stream was unavailable at sample 65, so no forced reconnect occurred. Controlled invalidation and recovery duration are unmeasured. MQTT queue peak was 1 with no overflow. No final discovery or candle error was reported. This build aggregates several validation errors into the same category. Add per-generation rejection counters before a further authorized run to isolate the failure without logging payloads.

Six option requests, four with multiple received symbols, produced four incomplete and two obsolete reports. Of 117 requested symbol observations, 77 counted as received (65.81%) and 24 were usable at processing (20.51%). Obsolete results are discarded before counting received rows. These counts do not establish provider omissions. No option call errors or throttles were recorded. Pacing passed. Peak was 6 requests in 60 seconds against 240 allowed locally, leaving 234. This low load cannot establish production capacity.

| Metric | n | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| Option request ms | 6 | 121.686 | 128.574 | 128.574 | 128.574 |
| Budget wait ms | 6 | 0.0005 | 135.563 | 135.563 | 135.563 |
| Processing ms | 6 | 0.836 | 1.112 | 1.112 | 1.112 |
| Backlog in symbols | 6 | 17 | 37 | 37 | 37 |
| Option age at receipt ms | 77 | 1793.595 | 5473.595 | 14638.595 | 14638.595 |
| Equity age at pairing ms | 24 | 362.077 | 599.264 | 599.298 | 599.298 |

Access alone does not establish retention rights or historical bid/ask coverage. Phase 2 remains on hold for diagnosis, successful regular-session validation and independent review. Keep PR #2 unmerged.

## Phase 2 targeted re-review — December 14, 2026

Read the [complete re-review of 9943974](https://github.com/heyronith/options/pull/2#issuecomment-7720924417). The AAPL pilot remains limited to December 18 monthly contracts. Renew the product rules and 2026 calendar and validate broader symbol and expiration coverage before any strategy evaluation.

- [Webull option snapshots](https://developer.webull.com/apis/docs/reference/option-snapshot/) distinguish quote and last-trade times. The read-only adapter still validates source fields. State retains only a typed bid, ask, sizes, identity, quality and book timestamp with original receipt and availability. Trade, volume, open interest, IV and Greeks are unavailable to decision consumers. No synthetic timestamps or auxiliary history. Future trade times still fail closed. Equal-time price or size changes suppress the book. An omission requires a newer BBO. State and polling regressions cover all four changed book fields, auxiliary-only updates, stale books, omission and recovery.
- The 130-sample production controller now reports coverage for the first and second 65 samples and overall. Temporal availability counts samples with any decision pair. Synchronized coverage divides total fresh pair observations by total admitted contract slots across samples. Received and usable fractions use requested symbols across completed batch reports. Zero denominators are unavailable. The report includes longest available and empty sample runs, candle availability and tail quantiles. A separate event-driven observer measures monotonic time from forced disconnect to first observed usable pair in a later stream generation. A missing recovery duration cannot establish recovery. Sampled coverage cannot prove continuous readiness between samples.
- December 15 at 09:00 Chicago is scheduled for a single owner-approved app challenge. No authenticated run during this correction. Report actual coverage, recovery, latency, quote ages, candle counts, rolling peak and errors independently of the exercise status.
- Rechecked [permissions](https://developer.webull.com/apis/docs/market-data-api/faq/), [subscriptions](https://developer.webull.com/apis/docs/market-data-api/subscribe-quotes/), [option trades](https://developer.webull.com/apis/docs/reference/option-tick/), [bars](https://developer.webull.com/apis/docs/reference/option-historical-bars/) and SDK 3.1.3. No verified historical BBO or as-of chain query, account entitlement lookup or US account-specific storage license found. Check active non-display products in My Permission and applicable signed agreements before retention or replay. Keep raw persistence and historical fill evaluation disabled.
- Locked Python 3.12.13 validation using the commands below passed with 130 tests and one existing Paho warning. Lock, dependency compatibility, offline safety, diff, index and historical artifact checks passed. Await independent review and owner authorization. No merge or Phase 3.

## Phase 2 independent review corrections — December 14, 2026

**Hold for re-review.** This section supersedes the checkpoint below. Reviewed the [complete changes-required comment](https://github.com/heyronith/options/pull/2#issuecomment-7714034686) on `ac2c82d`. PR #2 stays draft. No change to the provider, safety policy or phase boundary. Production access here means owner-approved, transient market-data diagnostics only.

### Contract qualification and production evidence

- `9655f59` introduced a dated resolver for the December 18, 2026 standard AAPL monthly series. Scope starts December 14, 2026 at midnight Eastern and ends at that series' regular close. All other products, dates, adjustments and unsupported metadata remain excluded. A dated rule narrows coverage and needs renewal. It avoids maintaining a manual table of thousands of instrument IDs. Webull remains the only feed.
- [Webull's contract schema](https://developer.webull.com/apis/docs/reference/option-contract-list/) supplies OCC identity, root, strike, penny indicator, cycle, rights, status and deliverables. Contract settlement must be physical. The separate delivery leg must be a single full-allocation equity delivery of 100 matching shares, regular T+1. The schema lists CCC as an equity clearing code. Unsupported codes fail closed. `bc252f1` compares exact decimal strike to the OCC suffix in thousandths without rounding, including for long zero-padded representations. Underlying identity must also match the stock snapshot. A matching symbol with a different option ID fails.
- Reviewed [Cboe's 2026 expiration calendar](https://cdn.cboe.com/resources/options/Cboe2026OPTIONSCalendar.pdf), [Nasdaq's holiday schedule](https://www.nasdaq.com/market-activity/stock-market-holiday-schedule), [Cboe's selected products](https://ir.cboe.com/news/news-details/2026/Cboe-Launches-Extended-Trading-Sessions-for-Select-Single-Stock-and-ETF-Options/default.aspx) and [expiration-day trading hours](https://www.cboe.com/document/tech-spec/document/technical-specifications/equity-options-extended-trading-hours-faq/). For this series the RTH cutoff is 16:00 ET and C1 curb ends 16:15 ET. Only RTH is in scope. Scheduled hours cannot establish broker access or an absence of halts. The calendar handles 2026 holidays, weekends, DST and early closes and fails closed outside 2026.
- [OCC By-Laws, Article I, Expiration Time](https://www.theocc.com/getcontentasset/3309eceb-56cf-48fc-b3b3-498669a24572/dfc3d011-8f63-43f6-9ed8-4b444333a1d0/occ_bylaws.pdf) gives the standard expiration time of 22:59 Central (23:59 Eastern). [Nasdaq ISE Options 3, sections 1 and 3](https://listingcenter.nasdaq.com/rulebook/ise/rules/ISE%20Options%203) and affirmative Webull penny membership give simple AAPL quoting increments of $0.01 below $3 and $0.05 at or above $3. These rules describe quoting increments only. No broker exercise deadline, fill, affordability or trade approval is inferred.
- Three additional owner-verified, after-hours checks used `.venv/bin/python -m optionsbeta.market_data.probe --authorize-read production --local-env --stock AAPL --samples 1 --verify-in-app --static-check`. The first isolated a leg clearing mismatch. The second confirmed CCC but still excluded every row. After the exact OCC comparison change, the third counted **3,596 records on 18 pages, 232 qualified, 3,364 excluded, zero duplicates**. One qualified contract matched the stock snapshot ID, OCC symbol, option snapshot ID and history group ID. This is aggregate evidence only. The earlier responses were discarded, so their exact strike formatting cannot be reconstructed.
- The final sampled option request took 116.7205 ms through normalization. The quote was 17,669.98327 seconds old and the equity depth was 4,159.30652 seconds old. Neither was usable. Each corrected historical check validated 200 option M1 rows spanning 269,940 seconds, and 390 completed stock minutes. The option sample spans gaps. This does not measure maximum lookback or sustained throughput. No raw observations or credentials were retained.

### Polling, time and candles

- `6c58faa` adds monotonic spacing in addition to the [per-endpoint limits](https://developer.webull.com/apis/docs/rate-limits/). At 20% headroom 300/min becomes 240/min, or at least 250 ms between option starts. Sandbox spacing is 2.5 s and the default one-second cadence reports degraded there. No idle burst credit. Admission considers recent service time, one spare dispatch where feasible and position capacity, with the configured shortlist as a ceiling. The runtime exposes capacity exclusions, transport status, per-pair availability and bounded coverage histories separately. Failures revoke transport health. A single omission suppresses that book without hiding valid neighbors.
- Deterministic simulations exercise 100 candidates with 36 or 100 liquid, a position, 530 dispatches per workload, 80 ms virtual latency, an omission and a 429. The tests check every rolling window, spacing, all admitted symbols, position priority, cooldown and recovery. At default pacing 57 candidates plus one position fit this policy. At simulated 400 ms service admission drops to 20 total and at 600 ms to the position alone with degraded status. These are controlled inputs and test assertions.
- `snapshot(symbol)` is a synchronous current decision. A supplied cutoff must exactly match the owner clock. Provider, receipt and processing time, stream generation, membership revision and state generation travel with the view. Tests cover a queued book, recovery, partial suppression, transport failure, stale cutoff after refresh, and delayed replies after revoked discovery. Time-travel queries require future replay infrastructure.
- `9655f59` uses the read-only [stock bars POST](https://developer.webull.com/apis/docs/reference/historical-bars/) and the [minute-bar FAQ](https://developer.webull.com/apis/docs/market-data-api/faq/). The SDK 3.1.3 setter drops false, so the request adds the boolean body parameter directly. The runtime checks matching stock identity, unadjusted RTH M1 OHLCV, UTC alignment, request-start finality and contiguous session coverage. Late, missing or conflicting bars withhold the series. It retains 256 bars with receipt, availability and generation. Gaps erase state. Option shortlist changes do not erase independent stock history. Exact request and synthetic concrete-adapter tests cover this path.

### Outstanding production gates

- `bc252f1` adds `.venv/bin/python -m optionsbeta.market_data.probe --authorize-read production --local-env --stock AAPL --regular-session --verify-in-app`. Run from the checkout only with an owner present for one app approval and exclusive app-key use. The guard refuses before credential access outside the reviewed session or with ten minutes or less remaining. After authentication the probe runs the actual supervised service for 130 one-second samples, attempts a controlled disconnect halfway, and measures decision pairs before and after a new generation. It reports counts, latency and age quantiles, queue pressure, failures, rolling peak, quota margin and complete candle depth. No raw data or tokens are logged. The [session enumeration](https://developer.webull.com/apis/docs/market-data-api/enumerations/) is checked conservatively. Verify the actual MQTT RTH field during the session.
- **Regular-session evidence is pending.** The US regular session had ended before these checks. No integrated production readiness, sustainable production capacity, or recovered fresh pair is claimed. The offline exercise and the actual after-hours endpoint checks are distinct.
- [Webull permissions](https://developer.webull.com/apis/docs/market-data-api/overview/) require separate OpenAPI non-display Nasdaq Basic or TotalView for stocks and OPRA Real-Time Non-Display for option quotations and last sales. Successful reads establish access only. Verify the exact active products in My Permission and obtain the applicable Webull and exchange subscriber terms for retention, internal replay, derived use and redistribution. The public API references do not establish these account-specific rights. Keep persistent collection disabled.
- [Option ticks](https://developer.webull.com/apis/docs/reference/option-tick/) are executed trades. [Option history](https://developer.webull.com/apis/docs/reference/option-historical-bars/) supplies bars. Neither provides a historical executable book. No verified as-of chain or historical bid/ask interface was established. Realistic fill validation remains blocked without licensed contemporaneous quotes and chain membership. No Phase 3, merge or live activation.

### Local reproduction

- With `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache`, ran `uv sync --extra dev --locked --python 3.12.13`, `uv lock --check --python 3.12.13`, `uv pip check` and `uv run --locked pytest -q`. All passed, 39 resolved and 38 installed packages compatible, 123 tests passed. One existing Paho 1.6.1 TLS deprecation warning. Webull SDK 3.1.3, protobuf 5.29.6 and requests 2.34.2 unchanged. No added dependencies.
- `uv run --locked python -m optionsbeta.market_data.probe` returned disabled. Config assertions checked offline replay, mock broker, settled cash, no leverage, one position, 5% trade and daily-loss caps, long calls and puts only, no overnight exposure, disabled submission and live mode. Configuration matches main. `git diff --check origin/main`, `git diff --cached --check`, `git check-ignore .env` and `.venv/bin/python scripts/scan.py` cover whitespace, local credentials exclusion and heuristic index/history scans. Review final CI results on the PR.

## Earlier Phase 2 review candidate — 2026-12-14

Branch `phase-02-market-data`, [draft PR #2](https://github.com/heyronith/options/pull/2). Synchronized with origin at `c91b799` before editing. Both PR checkpoint comments were reviewed. Neither was an independent approval. The approved architecture remains Webull-only. During this task the owner authorized authenticated read-only market-data validation. No paid subscriptions, account changes, order operations, live mode or persistent capture.

### Implementation record

- **2A** — `937afd5` added explicit membership, strict standard contracts, bounded quote/candle histories, positive two-sided books, failure watermarks, source and receipt cutoffs, contract association, freshness and synchronization. The old tests now explicitly construct complete synthetic books and admit contracts. Targeted primitives suite passed 8 tests.
- **2B** — `9fa55d7` added a typed allowlist of real v3 SDK requests, finite worker slots, cancellation isolation, response cleanup and sanitized failures. SDK and broker tests passed 17 tests at that point. The actual SDK reads use request-level timeouts and disabled automatic retries. The owner supplies a single environment and budget instance.
- **2C** — `3c400a5` added the SDK thread bridge, actual protobuf decoding, receipt stamping, generation isolation, acknowledgement, recovery, capped backoff, gaps and invalidation on any exit. Targeted stream suites passed 8 tests. A later check added a watchdog per symbol, including when other books keep updating.
- **2D** — `f03e671` added bounded atomic discovery, DTE filtering in New York calendar days, deduplication and shortlisting. Discovery and SDK suites passed 25 tests. The public HTML initially appeared to omit the schema. Inspection of the first-party rendered [contract reference](https://developer.webull.com/apis/docs/reference/option-contract-list/) asset `a5882931.82551d82.js` established the data array, pagination key, status, style, multiplier and deliverables. Added the production mapping, including OCC symbol consistency checks, in the subsequent probe work. Exact expiration time and tick size remain independent inputs. A date and penny-program flag are insufficient. Without verified terms no production contract can enter decision state.
- **2E** — `13b0538` integrated adaptive polling, stale or missing suppression, generation checks, one outstanding batch, age and skew checks, per-endpoint rolling windows and bounded metrics. Every fourth batch rotates one due slot, including under sustained liquid demand. Polling, primitives and broker tests passed 21 tests. The first headroom test selected 90%, leaving zero slots for a local six-request configuration guard. The test now uses 80% and verifies exhaustion without weakening capacity checks.
- **2F** — `bfe74ce` added the opt-in aggregate probe, later extended to separate sandbox and production hosts and owner-only local files. Probe, SDK, discovery and MQTT suites passed 31 tests at that point. The pinned stream initializer ordinarily checks configuration and can create and save access tokens. The probe makes the configuration GET explicitly and rejects ambiguous configurations. When two-factor authentication is required, an extra opt-in allows one in-memory [Webull login challenge](https://developer.webull.com/apis/docs/authentication/token/) and verification checks bounded by 295 seconds. No SDK token file is read or written. The probe disables SDK logging and SDK reconnect, and uses the HTTP subscription solely for market data. This is a version-specific SDK hook to recheck before upgrading.
- **2G** — `6a639ec` added the TaskGroup runtime, fresh HTTP depth plus MQTT recovery, option discovery, position-aware updates, immutable views, fail-closed shutdown and repeatable integration tests. The first shutdown test expected an extra wait_for task. Python 3.12 ran it inline, so the assertion now requires only the current task to remain. Both Actions runs passed at this intermediate head. The final test also drives actual SDK request objects and message decoding through the whole runtime with synthetic data.

### Sources and limits

- [Webull rate limits](https://developer.webull.com/apis/docs/rate-limits/) specify per-app, per-endpoint quotas. The stock snapshot, stock depth, option snapshots and option bars have 30 sandbox or 300 production requests per minute. Contracts have 30 or 60. Subscription uses the more conservative 30 or 60 listing. Authentication challenge and status checks each have a 10 per 10-second window. The internal configuration check uses a local maximum of six per minute before headroom. No published config quota was assumed. [Permissions and FAQ](https://developer.webull.com/apis/docs/market-data-api/faq/) distinguish OpenAPI Nasdaq stock and OPRA option entitlements and describe delayed data and missing replay. Access does not establish retention or redistribution rights. These remain unresolved. No vendor payloads are stored in the project.
- [SDK guide and hosts](https://developer.webull.com/apis/docs/market-data-api/getting-started/), [stream format](https://developer.webull.com/apis/docs/market-data-api/data-streaming-api/), [stock depth](https://developer.webull.com/apis/docs/reference/quotes/), [option snapshots](https://developer.webull.com/apis/docs/reference/option-snapshot/) and [option bars](https://developer.webull.com/apis/docs/reference/option-historical-bars/) checked against installed SDK 3.1.3. Stock depth and option quote time use UTC epoch ms. MQTT Basic time is the provider message time. Queue and request intervals use monotonic ns. Option history provides bars, no historical executable books. Numerical and latency settings are experimental. The full system may remain degraded when demand exceeds available quota.
- No additional runtime dependency or architecture change. CPython 3.12.13, Apache-2.0 Webull SDK 3.1.3, Paho MQTT 1.6.1, protobuf 5.29.6 and requests 2.34.2 in the existing lock. The installed Paho client triggers a Python TLS protocol deprecation warning on construction. TLS remains enabled. The SDK owns blocking I/O. Native calls cannot be forcibly stopped and use bounded worker admission, network deadlines and explicit cleanup failure.

### Reproduction and validation

Run from the repository root with `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache` in this workspace. The checkout initially passed 59 tests.

- `uv sync --extra dev --locked --python 3.12.13`, `uv lock --check --python 3.12.13` and `uv pip check` passed. The lock resolved 39 packages and 38 installed packages checked compatible.
- `uv run --locked pytest -q` passed 112 tests with one Paho TLS deprecation warning. `uv run --locked python -m optionsbeta.market_data.probe` returned disabled. Loaded `config/system.yaml` and asserted mock offline replay, 5% trade and daily caps, mandatory settled cash, one position, long calls and puts only, no leverage/overnight, and disabled orders/live mode. No risk settings changed.
- `uv run --locked python scripts/measure_synthetic.py` measured 10,000 synthetic single-book protobuf decodes, normalizations and state writes after 100 warmups. One local run measured p50 5,666 ns, p95 5,875 ns and p99 7,000 ns. This excludes sockets, callback queues, polling, scheduling and application load.
- `git diff --check origin/main...HEAD`, `git diff --cached --check`, `.venv/bin/python scripts/scan.py` and `git check-ignore .env` check whitespace, indexed files, reachable historical blobs and messages, secret patterns, binaries, restricted artifact names and synthetic fixture labeling. The scan is heuristic and supplements inspection. The local file is ignored. No secrets, account identifiers or market observations belong in Git.

### Authenticated validation and review gate

- The first local attempt found an empty private file and stopped before network access. After the owner saved the production credentials, Webull accepted the signed configuration query. The initial diagnostic refused a token-required configuration. The updated probe used the SDK's login and check requests with one in-memory challenge and a bounded verification window. The request reached pending status, but the probe did not receive an active session before the deadline. A timeout does not establish an entitlement denial.
- With the owner ready for a second request, the app verified an in-memory session. A single production AAPL probe after the regular close validated stock snapshot and one-level depth fields. The depth was 7.414 seconds old. The chain returned 3,596 records across 18 pages with no repeated IDs. All 3,596 had the ten fields counted by the presence check, which does not validate their values. All were excluded because independent expiration-time and tick-size evidence was absent. A diagnostic listed call was used only to check data access. Three sequential option responses took 100.247, 104.584 and 103.725 ms (SDK through normalization), 308.647 ms total including loop overhead. The observed burst rate was 9.72 samples/s, not a sustainable rate. Provider quote age increased from 224.069 to 224.277 seconds. None passed the two-second freshness gate. Market access during this probe cannot establish real-time licensing, permission to retain data, or regular-session performance.
- The first verified run received a subscription acknowledgement and successful history HTTP response, but the stream and historical bar validators both reported malformed data. No books or bars were saved. The installed 3.1.3 `NoticeDecoder` confirms status type 1001 and permission preemption type 1002. The follow-up adapter handles explicit zero-drop status separately and fails closed on losses or preemption. Allowlisted diagnostic checks report field presence and identity matches without logging payloads.
- **Follow-up production result** — The owner approved one additional challenge. After app verification the probe received a subscription acknowledgement, one status notice and a valid MQTT quote matching both the stock symbol and snapshot ID. Its Basic timestamp was 1.584 ms behind the local probe clock when sampled. This is a single observed age, not one-way transport latency. The HTTP depth was 5.727 seconds old. Discovery again counted 3,596 entries over 18 pages with no duplicates. The option calls took 101.281, 110.927 and 120.746 ms, with quote ages of 379.668 to 379.900 seconds. Both probes ran after the regular close. No fresh production pair or continuous healthy session was demonstrated.
- The option M1 bars query returned a top-level array with one matching contract group and 200 entries in its result array. The first row had OHLCV and an offset-aware ISO time. The [published reference](https://developer.webull.com/apis/docs/reference/option-historical-bars/) specifies an extra outer result object, so the original parser rejected the bare array. Both shapes now have offline tests, including a synthetic 200-bar batch, duplicate times, mismatched identities and malformed prices. The corrected parser has not been rerun on an authenticated response. No samples were retained for offline reprocessing. Time span, completeness of all rows and longer historical lookbacks remain unverified.
- Reproduction with the owner's explicit approval only: `.venv/bin/python -m optionsbeta.market_data.probe --authorize-read production --local-env --stock AAPL --samples 3 --verify-in-app`. The local file remains ignored. Avoid reissuing unverified login requests. No credentials, identifiers or provider payloads are included in these results.
- The final offline regression cases bound the number of pending login polls under a virtual clock and confirm readiness is revoked after an empty option batch until a synchronized replacement arrives. A transient polling failure now suppresses the previous book immediately, including during retry backoff. Both Actions events passed at `916a015` and `a82135b`. The PR links the final head checks. The offline subsystem is ready for independent technical review. Phase 2 remains open. Follow up with authorized regular-session freshness and quota measurements, bar validation, contract terms and entitlement/usage evidence. No merge or Phase 3 without independent acceptance and explicit owner authorization.

## Historical checkpoints

The entries below record earlier scopes and results. The review candidate above supersedes their status and permission statements.

## Phase 2 start — 2026-12-14

- Independent review accepted Phase 0/1 at `da63945a0239be8f689dd4a3b47b7696230928af`. The owner authorized merge; PR #1 merged as `40d63488f51a348510e690c3e4f77c3a331459c9`. Phase 2 branch: `phase-02-market-data`.
- Owner approved Webull exclusively: equity MQTT and prioritized option HTTP snapshots, no alternative providers or new paid subscriptions. No permission was given to access credentials or send authenticated requests.
- Current official [streaming guide](https://developer.webull.com/apis/docs/market-data-api/data-streaming-api/) lists equities but not options. The [SDK guide](https://developer.webull.com/apis/docs/market-data-api/getting-started/) documents `DataStreamingClient`, callbacks, `subscribe` and `connect_and_loop_forever`. The [FAQ](https://developer.webull.com/apis/docs/market-data-api/faq/) says reconnect requires resubscription and missed messages are not replayed. Option [snapshot documentation](https://developer.webull.com/apis/docs/reference/option-snapshot/) defines `quote_time` as the bid/ask update time, distinct from response latency, and limits batches to 20 symbols. [Permissions](https://developer.webull.com/apis/docs/market-data-api/overview/) list OpenAPI equity and OPRA non-display permissions; the owner reports existing access, but exact entitlements, rights and retention remain unverified.
- Phase 2 implementation, SDK compatibility, authenticated connectivity, historical coverage and latency measurements are not complete. No real data, credentials or orders were accessed. Resume by verifying exact SDK methods and response schemas and implementing the approved components with deterministic fixtures; do not claim completion before acceptance tests and independent review.

### Offline primitives checkpoint

- Follow-up: cancellation now invalidates state and clears buffered quotes, including cancellation during backoff; exponential backoff resets only after a configurable stable period. A deterministic unstable-connection regression was added. `uv run --locked pytest -q`: 59 passed; `uv lock --check --python 3.12.13`: passed. **2C remains incomplete:** SDK transport adapter, decoded equity ingestion, concrete snapshot recovery, connection-generation isolation and comprehensive lifecycle tests remain outstanding. No authenticated requests were made.

- Added an injected async equity transport protocol and a preliminary session loop with bounded queue, explicit overflow, disconnect invalidation, resubscription, recovery callback and capped backoff. A synthetic fake exercises disconnect/recovery; locked suite 58 passed. An initial test run had a non-yielding fake and was interrupted, then fixed. **Phase 2C remains incomplete:** no Webull SDK transport adapter or equity message decoder, no complete lifecycle/overflow/backoff integration coverage, and no verified snapshot recovery implementation. Do not use this scaffold as a live integration.

- Phase 2C–2G acceptance criteria are recorded in IMPLEMENTATION_PLAN.md. A preliminary stream lifecycle tracks disconnected, subscribing and recovered states and an open/closed gap; synthetic regression passed. **2C remains incomplete:** MQTT transport, message normalization, bounded ingestion and automatic reconnect/resubscription are not yet implemented. Full locked test suite at this checkpoint: 57 passed. Do not treat the lifecycle helper as an integration.

- Subsequent guidance verified `Basic.timestamp` as epoch milliseconds and the contract request parameters in the published 3.1.3 wheel. Added exact integer conversion and a request parameter boundary. Installed and locked `webull-openapi-python-sdk==3.1.3` and dependencies on macOS ARM64 / Python 3.12; imports of `DataStreamingClient`, `Instrument`, and `GetOptionContractsRequestV2` passed, and the documented method signatures were inspected without credentials or client initialization. This is not an authenticated connectivity test.
- Fixed as-of selection to reject observations received after the decision cutoff and changed the scheduler's reserved slot to choose the oldest due candidate across all tiers. Seven targeted tests passed, including sustained load across position, liquid and other tiers. These changes are still in progress; actual end-to-end polling, ingestion, reconnection, metadata and connectivity utility are not complete.

- Follow-up SDK verification: downloaded the public `webull-openapi-python-sdk` 3.1.3 wheel, SHA-256 `87ff2af8a7d4a39ae40bde40931a7a37a1bb5367653743ea1572bd79052cbd7b`, matching PyPI. Its `BasicResult` converts `timestamp / 1000` to UTC; its v3 `GetOptionContractsRequestV2` defines the contract-list path and `category`, `underlying_symbols`, and `pagination_key` request fields. Added exact integer epoch-ms conversion and a small request parameter boundary; these do not connect to Webull, page responses, or establish provider timestamp semantics beyond the SDK conversion. The SDK is not yet installed or locked as a runtime dependency.
- Added a lower-priority polling reservation every fourth position-only batch and a deterministic regression. This does not yet establish end-to-end scheduling fairness under real limits, or implement network polling. New tests for timestamp conversion and request parameters pass. Full locked suite: 54 passed; locked sync and lock check passed. No authenticated calls, credentials, real data, or order submission.
- MQTT ingestion, chain discovery pagination and response normalization, polling orchestration, centralized multi-endpoint budgets, reconnect/gap handling, contract metadata validation, read-only connectivity utility, SDK dependency compatibility and deterministic end-to-end integration tests are still outstanding. Unknown provider response fields remain isolated. Draft PR #2 is not ready for review or merge.

- Added a single-owner monotonic rolling-window rate limiter with configurable headroom and a conservative full-window startup delay; a bounded priority scheduler; and bounded quote/candle storage with duplicate, conflict, out-of-order and future detection plus freshness/skew checks. These are independent primitives, not a connected ingestion pipeline. Scheduler fairness, network failure orchestration, multi-endpoint centralized budgets, gap lifecycle and metadata validation remain to be implemented.
- Webull's [published stream definition](https://developer.webull.com/apis/docs/market-data-api/data-streaming-api/) describes `Basic.timestamp` as a string without specifying its unit; the SDK wheel evidence above establishes milliseconds. The currently rendered [contract-list reference](https://developer.webull.com/apis/docs/reference/option-contract-list/) omits response fields. SDK source confirms `DataStreamingClient.subscribe(symbols, category, sub_types, depth=None, overnight_required=None)`, but SDK installation/import and callback payload compatibility are unverified. No authenticated requests were made.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv sync --extra dev --locked` and `uv run --locked pytest -q`: 51 passed. An initial sandboxed rebuild failed due to DNS access; rerunning the locked sync with approved network access succeeded. No real connectivity, performance, data rights or retention validation performed. Draft PR #2 remains incomplete and must not be merged.

Status: Phase 0 audit complete; Phase 1 scaffold complete. No brokerage account access, credentials, real market data, model benchmark, historical performance evaluation, order submission, or live trading has occurred.

## Phase 0 audit

The compatibility/API audit and sources are recorded in [PHASE0_AUDIT.md](PHASE0_AUDIT.md). Critical architectural findings:

- The reviewed Webull public market stream lists stocks, ETFs, futures, crypto and event contracts, but not options. Option snapshots are documented as HTTP requests with a 20-symbol cap; history provides trades and OHLCV, not historical bid/ask quotes and displayed sizes. This does not support the proposed streamed option quote hot path or realistic quote-based historical fill validation.
- Webull OpenAPI option data requires an approved/funded account and a separate OPRA real-time non-display entitlement. The user's entitlement, cost, permissions, and data-use rights are unverified.
- The public option contract listing schema did not expose enough reviewed detail to validate adjusted deliverables, multiplier, exercise and settlement fields. Contract ingestion must fail closed until this is verified.
- The option snapshot response schema and field names are now confirmed from Webull's published page, but `instrument_id` is optional in its schema; the internal normalizer deliberately rejects records without it to preserve stable contract identity.
- A $100 starting value with a fixed 5% full-premium risk cap means the eligible standard option universe may often be empty. Keep the limit unchanged.
- Local PyTorch/MPS or forecasting-model performance, predictive edge, complete end-to-end latency and trade feasibility are unknown. No performance figures are claimed.

## Phase 1 implementation

- Added a Python 3.12.13 `uv` environment, exact direct pins and hash-locked `uv.lock`. Hatchling is pinned in both the build declaration and development extra so its build dependencies are in the lock.
- Added strict YAML config validation, immutable typed schemas using exact `Decimal` values and UTC nanosecond fields, explicit feature missingness, and conservative partial-data defaults.
- Added an injected system/replay clock, deterministic ordered replay, bounded asynchronous event fan-out, duplicate suppression, explicit backpressure, closed-bus and no-subscriber errors.
- Added a mock broker that accepts only explicitly marked synthetic fixtures, plus a read-only Webull option snapshot normalizer over an injected GET-only protocol. This adapter is tested with a fake transport; no Webull client, credentials or network endpoint were called.
- Added `.env.example` with names only and `.gitignore` rules for secrets, generated environments, data, models and logs. No order submission interface exists; config rejects live mode and any enabled order submission.
- Added README setup/run instructions. When the Phase 1 scaffold was first completed, the local workspace had no `.git` metadata; the GitHub bootstrap for this review is recorded below.

## Validation and environment

- Local runtime observed: macOS 26.5.2 ARM64, CPython 3.12.13; system `python3` still resolves to 3.9.6. The user's M4/24 GB machine specification is treated as supplied context; model/thermal benchmarks were not run.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv sync --extra dev --locked --python 3.12.13` — passed; project built and exact locked dependencies installed.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13` — passed; 17 packages resolved consistently.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked pytest -q` — passed, 28 tests in 0.10s. Intermediate validation caught a stale enum default and a stale midpoint docstring assertion; both were corrected before the passing run.
- Config smoke check — passed, output `offline_replay mock False False` (mode, broker, order submission, live trading). Read-only surface scan found no POST or order submission methods. `.env` is ignored while `.env.example` remains included.

## GitHub workflow bootstrap and security audit

- Initial state: the local workspace had no `.git` directory or history. The designated GitHub repository was empty, public, defaulted to `main`, and had no branches. A minimal README root commit (`2aaca2a1e417a9af670bfa981b433031d58a6a89`) and a separate read-only CI bootstrap commit (`f707e69b3c5e8331c4d0341513d4d057ce020e9f`) were created on `main` so pull-request validation exists on the default branch.
- Security audit before publishing: inspected the complete project file inventory and searched for private-key blocks, common AWS/GitHub/OpenAI token forms, secret/access-token/account-number assignments and credential-bearing filenames. No credential-pattern matches or private identity files were found. There was no prior local Git history and the GitHub history initially had no commits. The only option-quote fixture is explicitly synthetic; there are no CSV, Parquet, database or external market-data files in the source tree.
- Expanded `.gitignore` for environment files, credential/key material, data/dataset/market-data directories, common market-data formats, databases, models, logs and local build/test artifacts. The `.env.example` names are the only allowed environment-file exception.
- Updated this `AGENTS.md` with the GitHub single-source-of-truth protocol, per-phase branches and pull requests, mandatory independent review, explicit merge/live-trading authorization, security scans, progress records and architecture-approval rules. Added a pull-request template for acceptance, validation, safety, blockers and review.
- Added a minimal-permission GitHub Actions workflow, pinned to immutable action commit SHAs. It runs on `phase-*` branch pushes and pull requests to `main`; it installs the locked environment, checks the lock, asserts offline/risk safety, then runs tests. The first remote push run for implementation commit `9aeb05f2518f328f9e7a4086178286cd7f59742d` completed successfully (run `49352570558`). The later push and pull-request runs also passed; see the review checkpoint below.
- Local `gh auth status` reports the saved CLI token is invalid. GitHub writes were performed through the connected GitHub integration, which confirmed repository push/admin permission; the local `origin` uses the credential-free public HTTPS URL. No GitHub or brokerage token values were read or printed.
- Additional local checks after the workflow changes: 28 tests passed; lock check passed; offline safety assertion passed; Actions YAML parsed successfully with read-only workflow permissions; secret-pattern and data-artifact scans returned no hits.
- Review checkpoint: [PR #1](https://github.com/heyronith/options/pull/1) targets `main` and remains open/unmerged. The changes-required review comment is recorded at [issue comment 7711087305](https://github.com/heyronith/options/pull/1#issuecomment-7711087305); GitHub did not record it as a formal review because it came from the linked PR owner account. Corrections are being pushed for re-review. Do not merge or begin Phase 2 until independent technical review is complete and the user explicitly authorizes the next action.

## Review correction set — 2026-12-14

The review corrections remain on `phase-01-foundation`; no risk constraint or live-trading setting changed.

- **P1 — subscription cancellation:** replaced the two-child-task race in `Subscription.get()` with a single availability event and queue check. Cancellation before `get()` returns leaves the item queued; after return, the caller owns it. Close wakes waiters and queued events still drain. Added cancellation-before-publish, publish/cancel race, waiting-close, and replay-ack receipt tests.
- **P1 — replay clock as-of consistency:** replay now publishes one event and waits for every subscribed handler to acknowledge processing before advancing `ReplayClock`. A replay-session lock serializes producers sharing a clock. Tests use delayed handlers and two subscribers to prove both observe each event's own timestamp and test concurrent producers sharing the clock, with no `sleep(0)` scheduling assumption.
- **P1 — event schema contracts:** immutable event-type/payload and event-type/version registries currently support only version 1. Construction rejects mismatches/unknown versions; serialization revalidates the contract and payload mapping, including objects created through `model_construct()`. New versions require an explicit migration/compatibility change and test. Added mismatch, unsupported-version, serialization-invalid, and round-trip regression tests.
- **P2 — replay backpressure/failure behavior:** replay's acknowledgement barrier bounds in-flight events, so replay longer than queue capacity works with active consumers and a stalled consumer intentionally pauses the clock. Backpressure/no-subscriber failures occur before enqueue; the clock remains at the attempted event time and the same event can be retried after recovery. A subscriber closing after enqueue fails that event; it cannot be retried on the same bus. Added long-replay, genuinely stalled-consumer, pre-enqueue backpressure/retry, and post-enqueue subscriber-close tests.
- **P2 — Webull snapshot coverage and identity:** empty/partial provider batches for non-empty requests now raise `IncompleteSnapshotBatchError` with requested symbols, missing symbols, and the valid returned quotes. The adapter never caches quotes, so it cannot carry forward a missing quote or refresh its age. Duplicate instrument IDs, symbol-to-ID changes, ID-to-symbol changes, and fractional millisecond timestamps fail closed. Identity is committed only after a complete batch. Added empty/partial-after-complete, identity, duplicate-ID, and fractional timestamp regressions.
- **P2 — configuration normalization/uniqueness:** ticker names are uppercased before uniqueness checks; a `SafeLoader` subclass rejects duplicate YAML mapping keys at every level; configured forecast horizons must be multiples of the candle interval. Added negative tests for `SPY`/`spy`, duplicate YAML keys, and misaligned horizons.
- **Architecture gate retained:** the published Webull stream still does not document option events; option snapshots are rate-limited HTTP calls (300 requests/minute production, 30/minute sandbox; 20 symbols/request). Before Phase 2, obtain owner approval for either a bounded snapshot-polling research scope or an alternative entitled feed, with freshness, coverage, priority, retry and rate-limit budgets. Historical bid/ask coverage and data rights remain unverified; no quote-history-based fill validation or trading edge is claimed.
- **Validation on the corrected tree:** `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv sync --extra dev --locked` — passed; `uv lock --check --python 3.12.13` — passed; offline/mock/risk safety assertions — passed; `uv run --locked pytest -q` — **45 passed**. No dependency versions or lock entries changed.
- Await independent re-review on the pushed correction commit. Keep PR #1 open, do not merge and do not start Phase 2.

## Independent re-review corrections

- Producer cancellation and subscriber failure now invalidate the replay bus and clock; recovery requires a fresh bus and clock from a reconciled checkpoint. Ordinary publishing cannot bypass a pending replay barrier, and session failure is independent of dedupe eviction. Pre-enqueue backpressure remains retryable.
- Removed the duplicate test definition. Added bounded cancellation and subscriber-failure regressions, including a dedupe capacity of one and attempted ordinary publishing. Full locked suite: 47 passed. Lock validation and offline safety checks passed.
- Phase 3 must add a canonical event-type/version dispatcher for mixed-event deserialization before storage integration. Re-review remains pending; no merge or Phase 2 work is authorized.

## Remaining blockers and next steps

Do not begin a live or paper execution loop until Phase 2 verifies data interfaces and the missing option stream/quote history blocker is resolved or scope is explicitly redesigned. Next gated work is Phase 2 market-data ingestion, buffers, chain discovery, rate limiting and stale-data handling, using only verified read-only interfaces and clearly labeled fixtures. Later phases remain unstarted.

Before collecting or evaluating real options data, verify account eligibility, OPRA non-display permissions, price, retention/data-use rights and historical quote/chain coverage. Verify complete contract metadata and SDK behavior without introducing secrets. Without historical quotes, do not claim executable fills, edge, or strategy performance from option bars or trade prints.

No live activation is enabled or authorized. No live orders, real account access, invented fills, or fabricated market observations have been used.
