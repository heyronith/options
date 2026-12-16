# Phase 6 plan — opportunity scoring, forecast comparison, replay, conservative fills

**Status:** submitted for independent architectural review. This document is not that review. Implementation is not authorized until the plan is independently accepted and the owner authorizes implementation.
**Phase 5 close:** independent production-engineering ACCEPT [PR #13 comment 7782814596](https://github.com/heyronith/options/pull/13#issuecomment-7782814596) on exact head `9e41c8b0bc58b52f13929f90416dcbfdd86e458c`. Owner approved CRR as the final American engine, the V1 cash-ex-date eligibility restriction, and single-process exclusive writer/catalog ownership. Owner authorized merge of that exact head. Merge commit `994f0218a626702e700186e490248a98d8e65a45` on `main`.
**Defaults after merge:** `offline_replay`, mock broker, `forecasting.enabled=false`, `pricing.enabled=false`, `risk_free_rate=null`, Kronos-mini / Chronos-2, storage/R2/orders/live/real persistence off. Risk caps remain 5% trade and 5% daily loss, one open position, settled cash, no leverage, long calls/puts only, no overnight by design.
**G1 remains deferred.** Further G1 investigation is stopped. No real-data persistence, authenticated collection, live orders, or Phase 7.

This plan does not authorize strategy promotion, paper or live orders, real persistence, R2 enablement, calibrated trade probabilities, fee invention, or default-model changes.

Read-only source check for this plan: **2026-12-16**, against merged `main` at `994f021`. No new Webull calls, weight downloads, or fee-schedule assumptions were made for the plan.

---

## 1. Why this phase

Phases 4 and 5 produce versioned synthetic forecasts and remaining-calendar CRR American marks. Architecture still requires a later research path:

```text
as-of snapshot
  → complete forecast batch
  → CRR / OpenGreeks scenario marks
  → direct vs structural comparison
  → conservative fill and cost model
  → opportunity record with abstention
  → chronological replay / walk-forward report
```

Phase 6 implements that research path. It does not place orders, reserve capital, or claim a theoretical mark is an executable bid or ask.

Accepted carry-forwards that bind this phase **before** any consumer:

1. Pricing publication freshness, identity, and request-policy binding from Phase 5 remain mandatory. Stale or incomplete batches cannot score.
2. Joint scenarios stay unweighted sensitivity. They are not probabilities.
3. Direct Chronos observed-mid remains a separate comparison path. It is not averaged with structural marks and is not executable premium.
4. CRR is the American structural engine. QuantLib date-level American remains reference-only. European OpenGreeks remains comparison-only. There is no silent European fallback.
5. V1 trade eligibility excludes contracts with a scheduled cash ex-date during remaining contractual life. Known empty schedules are allowed. Unknown schedules fail closed. Nonempty remaining cash schedules stay diagnostic-only.
6. Storage for one root is single-process with exclusive writer and catalog ownership. Phase 6 must enforce singleton writer/catalog construction before any runtime scoring activation. No multiprocess or multiwriter architecture.
7. Observational 2 s freshness and 1 s skew remain candidate policy. Successful HTTP or a theoretical mark is not provider-confirmed executable currency.
8. Historical Webull option ticks and bars are not historical BBO. G3 remains unsatisfied. Phase 6 cannot claim realistic historical fills or executable historical PnL from those endpoints.

Phase 6 synthetic engineering can be built. Real-data strategy validation cannot be completed until G1 and G3 exist. If data or edge evidence is missing, the held-out report must say so and stop strategy promotion.

---

## 2. Non-goals that still bind

- Live or paper order submission, capital reservation, position management, or safety-supervisor trading states. Those are Phase 7–8.
- Treating a CRR/OpenGreeks theoretical mark, Chronos observed-mid, candle close, or last trade as a realizable bid or ask.
- Inventing historical BBO, displayed size, IV, rates, dividends, borrow, fills, or predictive edge.
- Further G1 investigation, 3E, 3F-real, authenticated Webull collection, real persistence, R2 enablement.
- Runtime LLMs, agents, NautilusTrader, CatBoost, LightGBM, Chronos-3 text steering.
- Changing risk limits, forcing trades, shorts, leverage, overnight holds, or relaxing the 2 s gate.
- Reopening accepted Phase 4 model selection or Phase 5 numerical/capacity work.
- Seconds-level forecasts from minute bars.
- Claiming profitability, capacity certification, or production-readiness.

---

## 3. Carry-forward gates

| Gate | Effect on Phase 6 |
|---|---|
| G1 unresolved | Synthetic fixtures only. No real quote/candle/IV persistence or real-data model evaluation |
| G3 | No quote-based historical fill claims and no executable historical PnL |
| G4 | No executable-freshness claims from observational pairs alone |
| G5 | Stay inside reviewed contract/calendar scope; unknown terms fail closed |
| Defaults off | `offline_replay`, mock broker, storage/R2/orders/live, `forecasting.enabled=false`, `pricing.enabled=false` |
| Phase 4/5 2 s envelope | Scoring consumes only complete, unexpired, policy-versioned, identity-bound batches |
| Exclusive writer/catalog | One process, one publisher, one catalog per storage root; enforce before scoring runtime activation |
| CRR eligibility | Remaining cash ex-date contracts are not trade-eligible |
| Research challengers retained | Kronos-base, Tokenizer-base, Chronos-3 Base stay local; pins remain. No new downloads |

---

## 4. Current interfaces this plan must reuse

Phase 6 does not invent a second forecast, pricing, or storage stack.

| Layer | Existing contract | Phase 6 use |
|---|---|---|
| Replay clock / event bus | `ReplayClock`, barrier replay, UTC ns | As-of scoring and fill simulation |
| Decision frames | `decision_replay.reconstruct_*`; missing frames/sequences invalidate | Historical decision reconstruction; no silent fill-in |
| Committed storage | `load_committed`, rights fence, exclusive writer authority | Synthetic replay inputs only |
| Forecasts | Complete operational batch, identity, 2 s gate, Kronos-mini / Chronos-2 | Opportunity inputs |
| Baselines | no-change and historical drift | Comparison paths, not substitutes |
| Pricing | `PricingRegistry.get` consumable batches only; diagnostic batches excluded | Structural marks and scenario grid |
| Comparisons | median-spot/median-IV structural mark vs Chronos observed-mid | Direct vs structural disagreement |
| Observed quotes | Phase 5 `ObservedPricingInputs` synthetic cutoff-bound spot/IV | Synthetic contemporaneous BBO when a labeled fixture supplies bid/ask |
| Risk defaults | 5%/5%, one position, settled cash, no leverage | Research size caps only; no reservation |
| Execution defaults | LIMIT, submission disabled, live disabled, max hold 900 s | Fill/timeout research assumptions, not order placement |

Phase 2 production views still do not expose last trade, volume, open interest, IV, or Greeks as trusted live scoring inputs. Phase 6 synthetic tests use labeled fixtures. Real runtime later requires permitted observations.

---

## 5. Architecture

### 5.1 Isolation

Scoring, comparison, fill simulation, and walk-forward evaluation run off the quote/order hot path. They consume immutable snapshots. They do not block risk or future order handling. Queues stay bounded. Overflow is an explicit rejection, not a silent drop of a scored opportunity.

One process owns one storage root, one `LocalParquetPublisher`, and one `SyntheticCatalog`. Construction of a second publisher or catalog for the same root fails closed. Replay readers may open the root after writers drain. The owner loop never waits on the writer fence.

### 5.2 Inputs at a decision cutoff

A scoring request binds:

- decision cutoff and paired monotonic time
- exact as-of snapshot identity: run, generation, stream generation, revision, frame sequence
- complete forecast IDs and operational inference policy
- consumable `PricingBatch` identity, including CRR engine version and dividend eligibility
- contemporaneous option bid/ask/size when present
- cost-assumption version
- fill-model version

Any missing, stale, mismatched, diagnostic-only, or ineligible input produces abstention. No interpolated quote, no future bar, no last-trade substitute.

### 5.3 Direct and structural comparison

Keep three labeled marks separate:

1. **Current-IV mathematical reprice** using observed spot and observed IV at the decision cutoff.
2. **Structural future mark** from Kronos spot quantiles and Chronos IV quantiles through the accepted CRR American path, labeled as unweighted scenario sensitivity. The median-spot/median-IV scenario is a comparison point, not an expected premium.
3. **Direct Chronos observed-mid forecast** at the same horizon and target timestamp.

Disagreement is recorded. Forecasts are not averaged, weighted, or described as a calibrated ensemble. Baseline no-change and drift reprice through the same CRR path so comparison is like-for-like. Greek ablations may be reported as research features; they are not proven signals.

### 5.4 Conservative fill model

Research fills use contemporaneous executable sides only:

- Buy-to-open fills no better than the contemporaneous ask, and only if displayed ask size covers the research quantity.
- Sell-to-close fills no worse than the contemporaneous bid, and only if displayed bid size covers the research quantity.
- Mid, theoretical mark, last trade, candle close, and Chronos observed-mid are not fill prices.
- Quote age uses request-start for HTTP retrieval and receipt plus provider-event lag for streams. Quote-change time is diagnostic only.
- Stale, crossed, one-sided, future-leading, missing-size, or observationally unsynchronized books do not fill.
- Latency, timeout, reject, and partial-fill research outcomes are explicit. A timeout is not a fill. A stop does not guarantee a fill.
- Spread, size, latency, and delay stresses are first-class tests.

Without a contemporaneous BBO fixture, the fill model returns `unfilled` / `no_quote_evidence`. It does not invent a book from bars or ticks.

### 5.5 Cost model

All-in research cost includes premium, spread already represented by bid/ask, and fees. Fees are not invented. Implementation must record the current official Webull options fee source, the assumption version, and fail closed if the schedule is unknown or unverified. Double-counting the spread is forbidden.

Hypothetical long-option P&L for a completed research round trip:

```text
multiplier * (exit_fill_bid_side - entry_fill_ask_side) - additional verified fees
```

Theoretical mark change is not P&L.

### 5.6 Opportunity record

Immutable `Opportunity` fields follow architecture:

- identity: `opportunity_id`, instrument, forecast IDs, snapshot/frame ID, cutoff, horizon, valid-until
- prices: estimated entry from contemporaneous ask when present; expected exit only from a labeled fill-model path
- economics: expected net P&L / return only when fill and cost evidence exist
- uncertainty: `probability_of_profit`, P&L quantiles, expected shortfall, fill probability, and calibration score stay unset until a calibrated model exists
- disagreement, liquidity, ranking: nullable; ranking is unset until validated
- decision: `ABSTAIN` is the default. `RESEARCH_CANDIDATE` is allowed only for synthetic engineering ranking. No live `TRADE` decision in Phase 6
- rejection reasons are mandatory on abstention

### 5.7 Research sizing

Phase 6 may compute a research quantity under the existing 5% full-premium cap and $100 starting research equity. It does not reserve cash. Unknown settled cash or fees fail closed. An empty eligible set is valid. Do not cheapen contracts, widen limits, or use poor marks to force a candidate.

### 5.8 Replay and walk-forward

Historical replay uses the injected clock and exact as-of events. Decision order is recorded frame sequence within run and clock domain, not UTC cutoff alone. Missing referenced observations or missing frame sequences invalidate the evaluation.

Walk-forward splits are chronological by session. No random train/test splits. No future covariates unless known at decision time. The final held-out sessions stay untouched until the report.

Because G1 and G3 are unresolved, Phase 6 walk-forward evidence is synthetic engineering evidence. The held-out report must state:

- no permitted real historical BBO dataset
- no real-data accuracy or fill evaluation
- no strategy promotion
- synthetic results labeled synthetic

If later permitted data exists, the same interfaces are reused. Promotion still requires independent review. Phase 6 itself stops at the report if there is no edge or no data.

### 5.9 Outputs and storage

Opportunity and research-outcome rows may be written only as labeled synthetic Parquet through the exclusive writer, with storage default-off. DuckDB may query those synthetic research datasets off the hot path. Real market-data persistence remains default-deny.

---

## 6. Proposed modules

No new third-party dependency is proposed. Implementation uses the existing locked stack.

```text
src/optionsbeta/strategy/
  types.py              Opportunity, FillEvidence, CostAssumption, ResearchDecision
  costs.py              versioned fail-closed fee assumptions
  fills.py              conservative bid/ask/size/latency fill model
  compare.py            current-IV, structural, direct, baseline reprices
  score.py              abstention-first opportunity construction
  replay.py             as-of scoring over decision frames
  walkforward.py        chronological splits and held-out report
  ownership.py          exclusive root / singleton writer-catalog enforcement
```

Config proposal, default-off:

```yaml
strategy:
  enabled: false
  fill_model: conservative_bid_ask_v1
  cost_assumption_version: null
  request_max_age_ms: 2000
```

`strategy.enabled=false` is required at merge of any later implementation. Enabling it for synthetic tests is local to tests. Real scoring activation is not authorized by this plan.

---

## 7. Implementation sequence after plan acceptance

Do not start this sequence until independent plan ACCEPT and explicit owner authorization.

| Subphase | Work | Evidence |
|---|---|---|
| 6A | Types, default-off config, exclusive writer/catalog ownership, fail-closed missing inputs | Ownership collision tests; defaults unchanged |
| 6B | Conservative fill and cost model on labeled synthetic BBO | Buy at ask, sell at bid, size, stale/crossed/timeout/partial; unknown fees fail closed |
| 6C | As-of replay over Phase 3 frames and committed synthetic observations | Missing frame/sequence invalidates; no future quote |
| 6D | Direct vs structural vs current-IV vs baseline CRR reprices | No averaging; identity bound to forecast/pricing batches |
| 6E | Abstention-first opportunity records | Diagnostic pricing, cash ex-date, stale, missing BBO → abstain |
| 6F | Chronological walk-forward harness and held-out synthetic report | Untouched holdout; report states no real data / no promotion |
| 6G | Cost, spread, latency, delay, and Greek/feature ablations | Stress results recorded; no frequency optimization |
| 6H | Cumulative offline and weighted regression, docs, independent review submission | Prior Phase 0–5 gates preserved; orders/live/real persistence off |

Each subphase keeps the 2 s gate, risk caps, CRR eligibility, and exclusive storage ownership. No subphase submits orders.

---

## 8. Acceptance criteria

Independent Phase 6 implementation review, if later requested, requires:

- reproducible chronological replay and walk-forward on labeled synthetic data
- conservative fills that never use mid/mark/last/close as executable prices
- direct and structural paths remain separate and identity-bound
- cost-aware baselines and ablations
- held-out report that records missing real data and refuses strategy promotion
- exclusive writer/catalog ownership enforced
- invalid, stale, ineligible, or incomplete inputs abstain
- cumulative Phase 0–5 tests still pass
- defaults remain offline/mock with forecasting, pricing, strategy, storage, orders, and live disabled

Not accepted as Phase 6 completion:

- a synthetic profit number described as edge
- historical bar/tick backtests described as executable fills
- ranking weights described as validated
- paper/live order paths
- G1 or G3 claims

---

## 9. Cumulative validation

Plan-PR validation:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
uv run --locked python scripts/scan.py
# defaults unchanged: forecasting.enabled=false, pricing.enabled=false, Kronos-mini, chronos-2
# no strategy implementation, no new dependency
```

Later implementation, if authorized, must also run the weighted suite:

```text
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
```

Preserve Phase 0–2 observational gates, Phase 3 synthetic storage fences, Phase 4 forecast fences, and Phase 5 pricing/writer fences.

---

## 10. Stop conditions

Stop and return to the owner if:

- plan review rejects conservative bid/ask fills or requires historical BBO that Webull does not document
- fee schedule cannot be verified without inventing costs
- exclusive writer/catalog ownership cannot be enforced without multiprocess infrastructure
- scoring would consume diagnostic pricing batches or cash-ex-date-ineligible contracts
- any path would persist real market data, submit orders, enable live trading, or start Phase 7
- missing data is papered over to produce a promoted strategy

No Phase 6 implementation in this plan PR. No Phase 7 work.

---

## 11. Review request

Independent architectural review is requested for this Phase 6 plan. The author cannot count this document as that review. Implementation starts only after independent plan ACCEPT and explicit owner authorization. G1, real-data persistence, live orders, and Phase 7 remain deferred.
