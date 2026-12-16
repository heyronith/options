# Phase 5 plan — OpenGreeks, QuantLib, pricing, Greeks, joint scenarios

**Status:** independently accepted at [PR #12 comment 7759190378](https://github.com/heyronith/options/pull/12#issuecomment-7759190378) on `acfb4b7` and merged (`0aef851`). Independent Phase 5 cumulative runtime HOLD [PR #13 comment 7779786898](https://github.com/heyronith/options/pull/13#issuecomment-7779786898) is corrected on `phase-05-pricing` and submitted for independent production-engineering acceptance. This document is not that review. V1 trade eligibility excludes scheduled cash ex-dates during remaining contractual life, subject to owner approval before merge.
**Phase 4 close:** independent ACCEPT [PR #10 comment 7759080889](https://github.com/heyronith/options/pull/10#issuecomment-7759080889) at exact head `0e313a0ca3f67bcd2d233dc69931f8c5ef333c09`. Owner authorized merge. Merge commit `0c5061892d904e05c5f1ef1ac47af59208c15195`. Phase 4 synthetic engineering is complete.
**Implementation:** 5A–5H on `phase-05-pricing`. Defaults remain `pricing.enabled=false` and `risk_free_rate=null`.
**G1 and real-data accuracy remain deferred.** No real-data persistence, live trading, or Phase 6.

This plan does not authorize opportunity scoring, paper orders, real persistence, authenticated Webull collection, calibrated trade probabilities, or default-model changes. `forecasting.enabled` stays `false`. Defaults remain Kronos-mini / Chronos-2.

Read-only public-source check: **2026-12-15**. Implementation later installed the pinned OpenGreeks and QuantLib wheels under explicit owner authorization. Measured hashes and numerical evidence are in [PROGRESS.md](PROGRESS.md).

---

## 1. Why this phase

Phase 4 produces versioned synthetic Kronos underlying forecasts and Chronos IV / observed-mid forecasts. Architecture still requires a later structural path:

```text
Kronos underlying + Chronos IV  →  joint scenarios  →  OpenGreeks / QuantLib  →  later opportunity discovery
```

Phase 5 implements that pricing and scenario layer on **synthetic engineering inputs**. It does not score trades, persist real quotes, or claim a theoretical mark is an executable bid or ask.

Accepted Phase 4 review carry-forwards that bind this phase **before** pricing consumers:

1. Version the inference policy, including requested max path length. Single-horizon and 15-step extracts currently share identity fields. Do not mix policies in one registry or replay.
2. Evaluate the operational multi-horizon path with the identical policy on committed Phase 3 replay.
3. Treat a request as complete only after every expected forecast record is present.
4. Keep original compute provenance separate from reuse and publication provenance.
5. Real use later requires actual paired as-of timestamps and fresh owner health. Phase 5 synthetic work must not invent those for real runtime.
6. Measure full pipeline / admission under load. Phase 4 `n=8` single repeats and one eight-contract refresh are not capacity certification.

Those items are integration readiness, not a reason to reopen the scoped Phase 4 engine or the full model matrix. Intermediate context/model combinations remain untested. Research challengers and pins stay.

---

## 2. Non-goals that still bind

- Real-data accuracy, calibration, walk-forward PnL, fills, or opportunity ranking.
- Treating a theoretical mark, model premium, or Chronos observed-mid forecast as a realizable bid or ask.
- Inventing IV, rates, dividends, borrow, or historical BBO.
- Phase 2 production views still do not expose last trade, volume, open interest, IV, or Greeks. Phase 5 must not pretend they do.
- Further G1 investigation, 3E, 3F-real, authenticated Webull collection, real persistence, R2 enablement.
- Orders, live trading, risk-limit changes, overnight, shorts, leverage.
- Runtime LLMs, agents, NautilusTrader, CatBoost, LightGBM, Chronos-3 text steering.
- Seconds-level forecasts from minute bars.
- Claiming QuantLib date-level evaluation is already intraday-faithful.
- Using OpenGreeks European formulas as the contract-appropriate engine for American equity options.

---

## 3. Carry-forward gates

| Gate | Effect on Phase 5 |
|---|---|
| G1 unresolved | Synthetic fixtures only. No real quote/candle/IV persistence or real-data model evaluation |
| G3 / G4 | No executable-premium or provider-confirmed freshness claims |
| Phase 2 IV/Greeks unavailable in live views | Pricing inputs for synthetic tests come from trusted synthetic fixtures, not runtime quote fields |
| Dated AAPL American monthly terms | American exercise, physical settlement, multiplier 100. European OpenGreeks is comparison only |
| Defaults off | `offline_replay`, mock broker, storage/R2/orders/live, `forecasting.enabled=false` |
| Phase 4 2 s publication envelope | Pricing consumes only complete, unexpired, policy-versioned forecast batches |
| Research challengers retained | Kronos-base, Tokenizer-base, Chronos-3 Base stay local; pins/checksums remain. No new downloads |

---

## 4. Read-only library discovery (2026-12-15)

Nothing below is a measured local benchmark. Vendor speed claims are maintainer-reported.

| Library | Current public version | License | ARM64 / Python | Plan implication |
|---|---|---|---|---|
| OpenGreeks | PyPI `0.2.0` (2026-05-31). Source HEAD observed `844f3175cf72ef228ae880cc86e936344161339b` | MIT | `cp39-abi3-macosx_11_0_arm64.whl`, SHA-256 `7379af064ace12513a9a945ea8757e5a2fe231f6b77abf175994f2353a457b8e`, 264626 bytes. Python `>=3.9`. Runtime dep `numpy`. | Candidate European Black-76 / Black-Scholes / Black-Scholes-Merton price, IV, and Greeks. **Not American.** Implementation pins the PyPI wheel, not floating `main`. |
| QuantLib Python | PyPI `1.44` (2026-10-13). Tag `v1.44` → commit `ab4cb476d35f7275834bc05b47d1324403d1823b` | BSD-3-Clause / modified BSD | `cp39-abi3-macosx_11_0_arm64.whl`, SHA-256 `202a97b6363718d4dcb6b0e5727a9f6c309ddeafb1a1d02f3e1d30060f187da3`, 15501946 bytes | Candidate American / dividend / finite-difference engine. Evaluation date is a date-level global/thread setting. Intraday remaining-time fidelity is untested. C++ core is not freely thread-safe; pricing stays off the quote/order hot path and does not share QuantLib objects across threads. |

OpenGreeks documented conventions, to be verified locally rather than assumed:

- First-order Greeks match `vollib` scaling: vega × 0.01, theta / 365, rho × 0.01.
- Higher-order Greeks are raw partials; charm/color/veta are per year of time-to-expiry.
- `t` is a year fraction supplied by the caller. The library does not own session clocks.
- README lists future American/tree models as not yet shipped.

QuantLib documented conventions, to be verified locally:

- `Settings.instance().setEvaluationDate(...)` must be set before term structures and engines.
- `ql.Date` is calendar-date, not UTC nanoseconds.
- Discrete dividends belong on the engine (`FixedDividend` + `AnalyticDividendEuropeanEngine` or `FdBlackScholesVanillaEngine`), not on a deprecated `DividendVanillaOption` constructor.
- `BinomialVanillaEngine` is not the discrete-dividend path. Finite-difference Black-Scholes is the candidate American/discrete-dividend engine.
- Continuous yield uses `BlackScholesMertonProcess`.

Implementation, after plan ACCEPT, adds an optional `pricing` extra with exact pins and wheel hashes. CI stays offline. No silent install during this plan PR.

---

## 5. Architecture fit

Unchanged isolation:

```text
Phase 4 forecast registry (complete, policy-versioned batch)
        │
Pricing tap / worker — never on the owner quote loop
        ├─ time-to-expiry adapter (UTC ns → documented year fraction)
        ├─ OpenGreeks European comparison engine
        ├─ QuantLib American / dividend engine
        ├─ finite-difference Greek checks
        └─ joint scenario generator (labeled sensitivity until calibrated)
        │
Pricing registry / immutable scenario prices
```

Rules:

- Pricing is off the quote/order hot path. Bounded queue. Fail closed on stale, incomplete, mixed-policy, or expired forecast batches.
- One authoritative pricing writer. Immutable `PricingInput` / `PricingResult` / `JointScenario` / `ScenarioPrice` snapshots.
- Money stays Decimal or integer ticks after conversion from library floats. Library internals may use float; persisted money does not.
- Theoretical price is not an executable bid, ask, or fill.
- Direct Chronos observed-mid forecasts remain a comparison path. They are not averaged with structural reprice.
- Missing rate, dividend schedule, IV, exercise style, multiplier, or expiration fails closed. No silent European fallback for American contracts.
- Unknown real dividend schedules cannot be invented. Synthetic tests may use labeled synthetic dividends.
- Risk-free rate is an explicit versioned assumption until a permitted rate source exists. No live rate fetch in this phase.
- 0DTE uses remaining calendar nanoseconds to contractual maturity. `decision_end_ns` remains the eligibility boundary. Elapsed or equal-to-cutoff expiry is rejected.
- QuantLib date-level American remains reference evidence only. Structural American pricing uses remaining-calendar CRR exact time, including 0DTE remaining contractual time. QuantLib 0DTE still fails closed because the 1.44 wheel has no intraday Date support.
- Joint spot/IV scenarios without permitted paired history are **scenario sensitivity only**. No calibrated probabilities, no independent multiplication of marginal quantiles as if they were joint probabilities.

Proposed config, default disabled, not implemented in this plan PR:

```yaml
pricing:
  enabled: false
  engine_preference: crr_american_remaining_calendar
  date_level_reference: quantlib_american
  european_comparison: opengreeks_bsm
  day_count: Actual365Fixed
  year_fraction_basis: actual365fixed_remaining_calendar_ns
  risk_free_rate: null
  dividend_assumption: fail_closed
```

`risk_free_rate: null` means pricing cannot run until an explicit versioned synthetic or later permitted rate is supplied. That is fail-closed, not a zero-rate default.

---

## 6. Schemas (internal, not vendor claims)

Keep architecture field names. Add explicit units and provenance.

- `PricingInput`: instrument_id, exercise_style, option_type, spot, strike, iv, valuation_timestamp_ns, expiration_or_decision_end_ns, time_to_expiry_years, risk_free_rate, rate_assumption_version, dividend_yield?, dividend_schedule?, dividend_assumption_version, multiplier, contract terms digest, forecast_ids[], inference_policy_id, synthetic.
- `PricingResult`: theoretical_price, intrinsic, extrinsic, delta/gamma/theta/vega/rho with unit labels, optional higher-order Greeks, pricing_model, engine_version, computation_latency_ms, valid, rejection_reasons[].
- `JointScenario`: scenario_id, forecast_ids[], as_of_ns, horizon_seconds, future_spot, future_iv, dependence_model_version, probability_weight?, assumptions_version. `probability_weight` stays unset unless a later calibrated dependence model exists.
- `ScenarioPrice`: scenario_id, instrument_id, theoretical_premium, estimated_future_bid?, estimated_future_ask?, assumptions_version. Bid/ask stay null unless a later conservative quote model exists. Phase 5 does not invent them.

Greek units in persisted results:

| Field | Persisted unit |
|---|---|
| delta | per 1.00 underlying |
| gamma | per 1.00 underlying |
| vega | per 1.00 volatility **and** a separately labeled per-vol-point view if needed |
| theta | per calendar day **and** raw per-year, both labeled |
| rho | per 1.00 rate **and** a separately labeled per-1% view if needed |

OpenGreeks/vollib scaled outputs are converted explicitly. Tests compare converted units, not mixed conventions.

---

## 7. Proposed implementation sequence after this plan is accepted

This plan PR does none of the following.

| ID | Work | Exit evidence |
|---|---|---|
| **5A** | Carry-forward forecast identity: version inference policy and max path length; reject mixed policies in one registry/replay | Identity tests; single-horizon vs 15-step IDs differ; mixed publish fails closed |
| **5B** | Committed Phase 3 replay uses the same operational 15-step policy as the live synthetic worker | Live/replay forecast equality on the operational path, not only per-horizon adapter calls |
| **5C** | Complete-batch fence and provenance split | Request incomplete until every expected record exists; compute vs reuse vs publication provenance stored separately |
| **5D** | Pin/install OpenGreeks and QuantLib wheels; license/hash scan; still no silent install | Pin table, wheel hashes, import on CPython 3.12 ARM64 |
| **5E** | OpenGreeks European reference and finite-difference checks; explicit unit conversion; invalid IV/time fail closed | Hull/Haug-style reference cases; FD tolerances recorded as measured, not vendor claims |
| **5F** | CRR exact-time American structural marks; QuantLib date-level American reference; continuous/discrete dividends; 0DTE remaining-calendar time | American ≥ intrinsic; European comparison labeled; QuantLib 0DTE fail-closed as reference; unknown dividends fail closed; known empty discrete schedules keep kind/version |
| **5G** | Joint scenario generator with versioned assumptions | Spot/IV scenarios from complete forecast batches; no probability claims; direct Chronos premium kept separate |
| **5H** | Cumulative synthetic freeze → forecast → price path; pipeline/admission measurement | Prior Phase 0–4 tests still pass; measured pricing latency/RSS; no hot-path block |

CI remains offline. Pricing stays default-disabled. Weighted forecast tests remain gated. No real-data tests.

Independent review is required before merge of this plan and before implementation. The author cannot count this document as review.

---

## 8. Cumulative validation

Phase 5 implementation, if later accepted, must preserve:

- Phase 0–2 core, replay, risk defaults, observational ingestion gates
- Phase 3 synthetic storage/replay fences; no real persistence
- Phase 4 forecast HOLD fences, 2 s publication gate, Kronos-mini / Chronos-2 defaults, `forecasting.enabled=false`
- Offline/mock, orders off, live off

New pricing tests use labeled synthetic spots, IVs, rates, and dividends. They do not collect or persist real market data.

Plan-PR validation:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast pytest -q
uv run --locked python scripts/scan.py
# defaults unchanged: forecasting.enabled=false, Kronos-mini, chronos-2
# no pricing extra, no OpenGreeks/QuantLib install
```

---

## 9. Stop conditions

Stop and return to the owner if:

- plan review rejects OpenGreeks, QuantLib, or American QuantLib as the contract-appropriate engine
- ARM64 wheels cannot be locked for CPython 3.12 without an unreviewed source build
- QuantLib cannot price the dated American AAPL terms without inventing dividends or rates
- 0DTE remaining-calendar American time cannot be represented without silently substituting a date-level QuantLib clock
- Phase 4 carry-forward identity/replay/batch fences cannot be added without mixing inference policies
- any path would persist real market data, submit orders, or enable live trading

No Phase 6 work.

---

## 10. Review request

Independent plan review accepted this document at [PR #12 comment 7759190378](https://github.com/heyronith/options/pull/12#issuecomment-7759190378). Owner authorized merge of the exact plan head and 5A–5H implementation. Independent Phase 5 review then HOLD at [PR #13 comment 7760431755](https://github.com/heyronith/options/pull/13#issuecomment-7760431755). Independent re-review is requested for the HOLD correction. This document is not that review. Measured results, the CRR exact-time American solution, QuantLib 0DTE fail-closed reference, and the 256-bar 2 s queued capacity are in [PROGRESS.md](PROGRESS.md).
