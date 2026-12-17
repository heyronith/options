# Phase 6 plan — production opportunity scoring, prospective replay, conservative fills

**Status:** revised and resubmitted for independent architectural review after the owner’s 2026-12-16 strategy change. This document is not that review. Implementation is not authorized until the plan is independently accepted and the owner authorizes implementation.
**Prior plan head:** `afb8812e421dfb1fbb2e42ac39036d45a567a463` on PR #14. That head assumed G1 deferred, synthetic-only evaluation, and no real persistence. The owner has superseded that sequencing.
**Phase 5 close:** independent production-engineering ACCEPT [PR #13 comment 7782814596](https://github.com/heyronith/options/pull/13#issuecomment-7782814596) on exact head `9e41c8b0bc58b52f13929f90416dcbfdd86e458c`. Owner approved CRR, V1 cash-ex-date eligibility, and exclusive single-process writer/catalog ownership. Merge commit `994f0218a626702e700186e490248a98d8e65a45`.
**Owner authorization:** [docs/OWNER_AUTHORIZATION_2026-12-16.md](docs/OWNER_AUTHORIZATION_2026-12-16.md).
**Companion workstream:** [PHASE3E_3F_REAL_PLAN.md](PHASE3E_3F_REAL_PLAN.md).
**Defaults:** `offline_replay`, mock broker, `forecasting.enabled=false`, `pricing.enabled=false`, `risk_free_rate=null`, Kronos-mini / Chronos-2, storage/R2/orders/live/real persistence off. Risk caps remain 5% / 5%, one open position, settled cash, no leverage, long calls/puts only, no overnight by design.

This plan does not authorize strategy promotion, paper or live orders, real persistence by itself, R2 enablement, calibrated trade probabilities without calibration evidence, fee invention, automatic retraining, or default-model changes.

Read-only source check for this revision: **2026-12-16**. No new Webull calls, weight downloads, fee-schedule assumptions, or fabricated quotes were used.

---

## 1. Why this phase

Phases 4 and 5 produce versioned forecasts and remaining-calendar CRR American marks. Architecture still requires a production research path:

```text
as-of snapshot
  → complete forecast batch
  → CRR / OpenGreeks scenario marks
  → direct Chronos vs structural CRR comparison
  → conservative fill and cost model
  → opportunity record, ranking, entry/exit with abstention
  → event-driven replay using the same production strategy components
  → chronological walk-forward, calibration, baseline, and performance report
```

The owner replaced purchased historical options quotes with prospective forward testing. Phase 6 therefore uses accumulating independently accepted 3F-real Webull observations. It does not fabricate historical BBO.

Phase 6 does not place orders, reserve capital, or treat a theoretical mark as an executable bid or ask.

Accepted carry-forwards that bind this phase:

1. Pricing publication freshness, identity, and request-policy binding remain mandatory. Stale or incomplete batches cannot score.
2. Joint scenarios stay unweighted sensitivity. They are not probabilities.
3. Direct Chronos observed-mid remains a separate comparison path. It is not averaged with structural marks and is not executable premium.
4. CRR is the American structural engine. QuantLib date-level American remains reference-only. European OpenGreeks remains comparison-only.
5. V1 trade eligibility excludes contracts with a scheduled cash ex-date during remaining contractual life. Known empty schedules are allowed. Unknown schedules fail closed. Nonempty remaining cash schedules stay diagnostic-only.
6. Storage for one root is single-process with exclusive writer and catalog ownership. Phase 6 consumes the Workstream A ownership enforcement before runtime scoring activation.
7. Observational 2 s freshness and 1 s skew remain candidate policy. Successful HTTP or a theoretical mark is not provider-confirmed executable currency.
8. Historical Webull option ticks and bars are not historical BBO. Prospective contemporaneous snapshots may support forward fill evaluation after 3F-real. They do not rewrite G3 for historical endpoints.

---

## 2. Non-goals that still bind

- Live or paper order submission, capital reservation, position management, or safety-supervisor trading states. Those are Phase 7–8.
- Treating a CRR/OpenGreeks theoretical mark, Chronos observed-mid, candle close, or last trade as a realizable bid or ask.
- Inventing historical BBO, displayed size, IV, rates, dividends, borrow, fills, fees, or predictive edge.
- Purchasing historical quote data.
- Runtime LLMs, agents, NautilusTrader, CatBoost, LightGBM, Chronos-3 text steering.
- Automatic model retraining or unvalidated strategy changes.
- Changing risk limits, forcing trades, shorts, leverage, overnight holds, or relaxing the 2 s gate.
- Reopening accepted Phase 4 model selection or Phase 5 numerical/capacity work.
- Seconds-level forecasts from minute bars.
- Claiming profitability, capacity certification, or production-readiness.
- Expanding beyond reviewed dated AAPL monthly scope without G5 review.

---

## 3. Carry-forward gates

| Gate | Effect on Phase 6 |
|---|---|
| G1 | Real-row evaluation requires independently accepted 3E evidence. Until then, engineering tests use labeled synthetic fixtures only |
| 3F-real | Prospective dataset accumulates only after independently accepted real persistence and per-session owner authorization |
| G3 | No historical fill or executable historical PnL claim from ticks/bars. Forward fill evaluation uses contemporaneous prospective BBO only |
| G4 | No executable-freshness claims from observational pairs alone |
| G5 | Stay inside reviewed contract/calendar scope; unknown terms fail closed |
| Defaults off | `offline_replay`, mock broker, storage/R2/orders/live, `forecasting.enabled=false`, `pricing.enabled=false`, `strategy.enabled=false` |
| Phase 4/5 2 s envelope | Scoring consumes only complete, unexpired, policy-versioned, identity-bound batches |
| Exclusive writer/catalog | One process, one publisher, one catalog per storage root; required before scoring runtime activation |
| CRR eligibility | Remaining cash ex-date contracts are not trade-eligible |
| Sample size | If prospective sessions are missing or too few, the report says so and stops promotion |
| Research challengers retained | Kronos-base, Tokenizer-base, Chronos-3 Base stay local; pins remain. No new downloads |

---

## 4. Current interfaces this plan must reuse

Phase 6 does not invent a second forecast, pricing, or storage stack.

| Layer | Existing contract | Phase 6 use |
|---|---|---|
| Replay clock / event bus | `ReplayClock`, barrier replay, UTC ns | As-of scoring and fill simulation |
| Decision frames | `decision_replay.reconstruct_*`; missing frames/sequences invalidate | Decision reconstruction; no silent fill-in |
| Committed storage | `load_committed`, rights fence, exclusive writer authority | Synthetic fixtures now; prospective REAL rows only after 3E/3F-real |
| Forecasts | Complete operational batch, identity, 2 s gate, Kronos-mini / Chronos-2 | Opportunity inputs. No automatic retrain |
| Baselines | no-change and historical drift | Comparison paths, not substitutes |
| Pricing | `PricingRegistry.get` consumable batches only; diagnostic batches excluded | Structural CRR marks and scenario grid |
| Comparisons | median-spot/median-IV structural mark vs Chronos observed-mid | Direct vs structural disagreement |
| Observed quotes | Contemporaneous bid/ask/size/IV/Greeks when present on a permitted observation | Entry/exit economics and fill evidence |
| Risk defaults | 5%/5%, one position, settled cash, no leverage | Research size caps only; no reservation |
| Execution defaults | LIMIT, submission disabled, live disabled, max hold 900 s | Fill/timeout research assumptions, not order placement |

Phase 2 production views still do not expose last trade, volume, open interest, IV, or Greeks as trusted live scoring inputs. 3F-real may persist those fields as observations. Phase 6 consumption requires identity, freshness, and entitlement binding. Missing IV or Greeks abstains; theoretical IV is not a substitute for an observed book.

---

## 5. Architecture

### 5.1 Isolation

Scoring, comparison, fill simulation, entry/exit research policy, and walk-forward evaluation run off the quote/order hot path. They consume immutable snapshots. They do not block risk or future order handling. Queues stay bounded. Overflow is an explicit rejection.

One process owns one storage root, one writer publisher, and one catalog. Construction of a second publisher or catalog for the same root fails closed. Replay readers may open the root after writers drain. The owner loop never waits on the writer fence.

### 5.2 Inputs at a decision cutoff

A scoring request binds:

- decision cutoff and paired monotonic time
- exact as-of snapshot identity: run, generation, stream generation, revision, frame sequence
- complete forecast IDs and operational inference policy
- consumable `PricingBatch` identity, including CRR engine version and dividend eligibility
- contemporaneous option bid/ask/size when present
- observed IV/Greeks when present and identity-bound
- cost-assumption version
- fill-model version
- ranking-policy version
- entry-policy version and exit-policy version

Any missing, stale, mismatched, diagnostic-only, or ineligible input produces abstention. No interpolated quote, no future bar, no last-trade substitute, no fabricated historical book.

### 5.3 Direct Chronos and structural CRR comparison

Keep three labeled marks separate:

1. **Current-IV mathematical reprice** using observed spot and observed IV at the decision cutoff, when observed IV exists.
2. **Structural future mark** from Kronos spot quantiles and Chronos IV quantiles through the accepted CRR American path, labeled as unweighted scenario sensitivity. The median-spot/median-IV scenario is a comparison point, not an expected premium.
3. **Direct Chronos observed-mid forecast** at the same horizon and target timestamp.

Disagreement is recorded. Forecasts are not averaged, weighted, or described as a calibrated ensemble. Baseline no-change and drift reprice through the same CRR path so comparison is like-for-like. Greek ablations may be reported as research features; they are not proven signals.

### 5.4 Cost-aware profitability and uncertainty

Hypothetical long-option P&L for a completed research round trip:

```text
multiplier * (exit_fill_bid_side - entry_fill_ask_side) - additional verified fees
```

All-in research cost includes premium, spread already represented by bid/ask, and fees. Fees are not invented. Implementation must record the current official Webull options fee source, the assumption version, and fail closed if the schedule is unknown or unverified. Double-counting the spread is forbidden.

Uncertainty fields stay unset until a calibrated model exists on prospective sessions:

- `probability_of_profit`
- P&L quantiles
- expected shortfall
- fill probability
- calibration score

Uncalibrated scenario grids may be reported as sensitivity. They are not probabilities. Theoretical mark change is not P&L.

### 5.5 Conservative fill model

Research fills use contemporaneous executable sides only:

- Buy-to-open fills no better than the contemporaneous ask, and only if displayed ask size covers the research quantity.
- Sell-to-close fills no worse than the contemporaneous bid, and only if displayed bid size covers the research quantity.
- Mid, theoretical mark, last trade, candle close, and Chronos observed-mid are not fill prices.
- Quote age uses request-start for HTTP retrieval and receipt plus provider-event lag for streams. Quote-change time is diagnostic only.
- Stale, crossed, one-sided, future-leading, missing-size, or observationally unsynchronized books do not fill.
- Latency, timeout, reject, and partial-fill research outcomes are explicit. A timeout is not a fill. A stop does not guarantee a fill.
- Spread, size, latency, and delay stresses are first-class tests.

Without a contemporaneous BBO observation or labeled fixture, the fill model returns `unfilled` / `no_quote_evidence`. It does not invent a book from bars or ticks.

### 5.6 Opportunity record, ranking, entry, and exit

Immutable `Opportunity` fields follow architecture. Decision defaults to `ABSTAIN`. Rejection reasons are mandatory on abstention.

Production ranking:

- Ranking score stays unset until walk-forward evidence exists on prospective sessions.
- Before that evidence, the ranker may order synthetic engineering candidates only, labeled synthetic, and must not emit a promoted production ranking.
- When evidence exists, ranking uses validated risk-adjusted net expectancy and capital use. Arbitrary model weights are forbidden.
- An empty eligible set is valid. Do not cheapen contracts, widen limits, or use poor marks to force a candidate.

Entry policy:

- Research candidate only when scoring, freshness, eligibility, contemporaneous BBO/size, verified costs, and risk caps all pass.
- Abstain on disagreement beyond the recorded research threshold only after that threshold is itself validated. Until then, disagreement is reported and the default remains abstain unless the plan-accepted engineering rule is an explicit fail-closed bound, not a tuned edge.
- No live `TRADE` decision in Phase 6.

Exit policy, research only:

- Evaluate continuation value versus immediate liquidation at the executable bid, accounting for costs and uncertainty.
- Record reasons `EDGE_DECAY`, `RISK_LIMIT`, `FORECAST_REVERSAL`, `TIME_LIMIT`, `SESSION_CLOSE`, `EMERGENCY`.
- Max hold remains 900 s. Session close and cash-ex-date ineligibility force exit research. No overnight hold.
- Exit research does not submit a paper or live order. Phase 7 owns order lifecycle.

### 5.7 Research sizing

Phase 6 may compute a research quantity under the existing 5% full-premium cap and $100 starting research equity. It does not reserve cash. Unknown settled cash or fees fail closed.

### 5.8 Event-driven replay using production components

Replay and later paper/shadow modes must call the same production strategy modules. A separate research-only scorer that diverges from production entry/exit is forbidden.

Historical replay uses the injected clock and exact as-of events. Decision order is recorded frame sequence within run and clock domain, not UTC cutoff alone. Missing referenced observations or missing frame sequences invalidate the evaluation.

Prospective replay consumes only independently accepted 3F-real rows whose rights evidence covers derived use. Synthetic fixtures remain labeled synthetic.

### 5.9 Chronological walk-forward, calibration, baselines, reporting

Walk-forward splits are chronological by session. No random train/test splits. No future covariates unless known at decision time. Final held-out sessions stay untouched until the report.

Until enough prospective sessions exist, the report states:

- accumulating prospective dataset, current session count
- no purchased historical BBO
- insufficient sample if the holdout cannot be formed
- no strategy promotion

When sessions accumulate, the report includes:

- forecast calibration: MAE/RMSE, pinball loss, directional accuracy, reliability of quantile forecasts
- baseline comparisons: no-change, drift, current-IV reprice, direct Chronos, structural CRR
- strategy performance: net expectancy after verified costs, drawdown, profit factor, fill rate, latency, uncertainty
- trade-selection bias, regime notes, multiple-testing caution, and sample size
- negative outcomes

A model that predicts price accurately may still have no tradable edge. Phase 6 stops at the report if there is no edge or no data. No automatic retrain or parameter search that changes production policy without independent review.

### 5.10 Outputs and storage

Opportunity, fill-evidence, and research-outcome rows may be written only through the exclusive writer. Synthetic rows stay labeled synthetic. Real derived research rows require 3E derived-use authorization. Real market-data persistence remains default-deny at merge.

---

## 6. Proposed modules

No new third-party dependency is proposed.

```text
src/optionsbeta/strategy/
  types.py              Opportunity, FillEvidence, CostAssumption, ResearchDecision
  costs.py              versioned fail-closed fee assumptions
  fills.py              conservative bid/ask/size/latency fill model
  compare.py            current-IV, structural CRR, direct Chronos, baseline reprices
  score.py              abstention-first opportunity construction
  rank.py               production ranking; unset until validated
  entry.py              entry policy with abstention
  exit.py               research exit policy; no order submission
  replay.py             as-of scoring over decision frames using the same components
  walkforward.py        chronological splits, calibration, baselines, held-out report
  ownership.py          consume exclusive root / singleton writer-catalog enforcement
```

Config proposal, default-off:

```yaml
strategy:
  enabled: false
  fill_model: conservative_bid_ask_v1
  cost_assumption_version: null
  ranking_policy_version: null
  entry_policy_version: null
  exit_policy_version: null
  request_max_age_ms: 2000
```

`strategy.enabled=false` is required at merge of any later implementation. Real scoring activation is not authorized by this plan.

---

## 7. Implementation sequence after plan acceptance

Do not start this sequence until independent plan ACCEPT and explicit owner authorization.

| Subphase | Work | Evidence |
|---|---|---|
| 6A | Types, default-off config, consume exclusive writer/catalog ownership, fail-closed missing inputs | Ownership collision tests; defaults unchanged |
| 6B | Conservative fill and cost model on labeled synthetic BBO, then later on permitted prospective BBO | Buy at ask, sell at bid, size, stale/crossed/timeout/partial; unknown fees fail closed |
| 6C | As-of replay over decision frames using production strategy components | Missing frame/sequence invalidates; no future quote |
| 6D | Direct Chronos vs structural CRR vs current-IV vs baseline reprices | No averaging; identity bound to forecast/pricing batches |
| 6E | Abstention-first opportunity records, research ranking, entry and exit policies | Diagnostic pricing, cash ex-date, stale, missing BBO → abstain |
| 6F | Chronological walk-forward, calibration, baselines, held-out report | Untouched holdout; insufficient prospective sample stops promotion |
| 6G | Cost, spread, latency, delay, and Greek/feature ablations | Stress results recorded; no frequency optimization |
| 6H | Cumulative offline and weighted regression, docs, independent review submission | Prior Phase 0–5 gates preserved; orders/live/real persistence off |

Synthetic engineering in 6A–6G may proceed in parallel with Workstream A after both plans are independently accepted. Real-data 6F evaluation waits for independently accepted 3F-real sessions. No subphase submits orders.

---

## 8. Acceptance criteria

Independent Phase 6 implementation review, if later requested, requires:

- production scoring, ranking, entry, and exit components with abstention
- direct Chronos and structural CRR paths remaining separate and identity-bound
- cost-aware profitability estimates with uncertainty unset until calibrated
- event-driven replay using the same production strategy components
- conservative bid/ask fills that never use mid/mark/last/close as executable prices
- chronological walk-forward, calibration, baseline comparisons, and a held-out report
- exclusive writer/catalog ownership enforced
- invalid, stale, ineligible, or incomplete inputs abstain
- prospective Webull observations used when available; no fabricated historical quotes
- missing or insufficient data stops promotion
- cumulative Phase 0–5 tests still pass
- defaults remain offline/mock with forecasting, pricing, strategy, storage, orders, and live disabled

Not accepted as Phase 6 completion:

- a synthetic profit number described as edge
- historical bar/tick backtests described as executable fills
- ranking weights described as validated without prospective evidence
- paper/live order paths
- G1 claims without recorded evidence
- automatic retraining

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

- plan review rejects conservative bid/ask fills
- fee schedule cannot be verified without inventing costs
- exclusive writer/catalog ownership cannot be enforced without multiprocess infrastructure
- scoring would consume diagnostic pricing batches or cash-ex-date-ineligible contracts
- any path would fabricate historical quotes, persist real market data without G1, submit orders, enable live trading, or start Phase 7 implementation
- missing prospective data is papered over to produce a promoted strategy
- production replay would use a different strategy implementation than later paper/shadow

No Phase 6 implementation in this plan PR. No Phase 7 implementation.

---

## 11. Review request

Independent architectural review is requested for this revised Phase 6 plan. The author cannot count this document as that review. Implementation starts only after independent plan ACCEPT and explicit owner authorization. Real-data evaluation additionally waits for independently accepted 3E / 3F-real evidence and sessions. Live orders remain forbidden.
