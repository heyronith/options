# Phase 6 plan — unpromoted research policy, causal fills, prospective replay

**Status:** targeted revision after independent HOLD [PR #14 comment 7791190877](https://github.com/heyronith/options/pull/14#issuecomment-7791190877) on exact head `15db837a04575bfe3118c2d0c6b57491df2066cc`. Core scoring, identity, prospective replay, conservative quote-side simulation, and no fabricated BBO were accepted in principle. This revision is submitted for independent review on the consolidated remaining-architecture head. Implementation is not authorized until that review accepts the plan and the owner authorizes implementation.
**Phase 5 close:** independent ACCEPT [PR #13 comment 7782814596](https://github.com/heyronith/options/pull/13#issuecomment-7782814596) on `9e41c8b`; merge `994f021`. Accepted forecasting and pricing algorithms are not reopened.
**Policy:** [docs/RESEARCH_PAPER_POLICY_V1.md](docs/RESEARCH_PAPER_POLICY_V1.md)
**Sequence:** [docs/REMAINING_ARCHITECTURE_SEQUENCE.md](docs/REMAINING_ARCHITECTURE_SEQUENCE.md)
**Defaults:** offline/mock, forecasting/pricing/strategy off, `risk_free_rate=null`, Kronos-mini / Chronos-2, storage/R2/orders/live/real persistence off. Risk caps 5%/5%, one position, settled cash, no leverage, long calls/puts, no overnight by design.

This plan does not authorize strategy promotion, live orders, real persistence by itself, calibrated probabilities, fee invention, automatic retraining, or default-model changes.

---

## 1. Why this phase

Phase 6 implements the production research path:

```text
as-of snapshot
  → complete forecast batch
  → CRR / OpenGreeks scenario marks
  → direct Chronos vs structural CRR comparison
  → conservative_limit_v1 fills and fail-closed costs
  → research_paper_v1 opportunity / entry / exit
  → exact event-driven replay
  → chronological walk-forward report
```

Engineering acceptance is separate from empirical strategy validation. Phase 6 engineering can be accepted on labeled fixtures and an insufficient-real-data report. Paper research may later run before profitability is established. Promotion waits for a frozen forward sample and independent empirical review.

Phase 6 does not place orders or reserve capital. Phase 7/8 consume the same strategy and fill components.

---

## 2. Non-goals

- Live orders, capital reservation, or safety-supervisor trading states. Those remain Phase 7–8 engineering.
- Treating marks, mids, last trades, or closes as executable prices.
- Inventing historical BBO, sizes, IV, rates, dividends, fees, fills, or edge.
- Purchasing historical quotes.
- Runtime LLMs/agents, NautilusTrader, CatBoost, LightGBM, Chronos-3 text steering.
- Automatic retraining or unvalidated policy changes.
- Relaxing risk, the 2 s gate, or CRR cash-ex-date eligibility.
- Reopening Phase 4 model selection or Phase 5 numerical work.
- Expanding beyond dated AAPL monthly without G5 review.
- Requiring demonstrated edge before Phase 7/8 engineering.

---

## 3. Carry-forward gates

| Gate | Effect |
|---|---|
| G1 | Blocks real-row activation, not fixture engineering |
| 3F-real | Real prospective replay waits for activation ACCEPT and authorized sessions |
| G3 | Ticks/bars are not historical BBO. Forward fills use contemporaneous prospective books only |
| G4 | No executable-freshness claim from observational pairs alone |
| G5 | Dated AAPL monthly only; unknown terms fail closed |
| 2 s / 1 s | Unchanged candidate observational policy |
| Exclusive ownership | Required before scoring activation; consume Workstream A ownership |
| Sample size | Insufficient prospective sample stops promotion claims, not engineering ACCEPT |
| Models | Kronos-mini / Chronos-2 / CRR unchanged. No new downloads or numerical sweep |

---

## 4. Interfaces reused

Replay clock, decision frames, committed storage, identity-bound forecasts, CRR/OpenGreeks pricing, observed quotes, and existing risk/execution defaults. Phase 6 does not invent a second stack.

Observed IV/Greeks may later be consumed only as identity-bound observations. Missing IV abstains. Theoretical IV is not a book substitute.

---

## 5. Architecture

### 5.1 Isolation and ownership

Scoring, comparison, fills, research policy, and walk-forward run off the hot path on immutable snapshots. One process owns one storage root. Replay readers do not construct a second writer.

### 5.2 Decision inputs

Bind cutoff, snapshot/frame identity, forecast IDs, pricing-batch identity, contemporaneous BBO/size, observed IV/Greeks when used, cost version, `conservative_limit_v1`, and `research_paper_v1`. Missing, stale, mismatched, diagnostic-only, or ineligible inputs abstain.

### 5.3 Direct Chronos vs structural CRR

Keep current-IV reprice, structural CRR median-spot/median-IV mark, and direct Chronos observed-mid separate. No averaging or ensemble claim. Baselines reprice through the same CRR path. No new model sweep.

### 5.4 Costs and uncertainty

Completed research P&L uses actual simulated fills:

```text
multiplier * (exit_fill - entry_fill) - verified_fees
```

Unknown fees fail closed. Spread is not double-counted. Candidate clearance in `research_paper_v1` is an uncalibrated hurdle, not expected P&L. Uncertainty and ranking scores stay unset until calibration evidence exists.

### 5.5 Causal conservative fills

Use [docs/RESEARCH_PAPER_POLICY_V1.md](docs/RESEARCH_PAPER_POLICY_V1.md) §3.

Required semantics:

- LIMIT orders only
- buy fill price = post-arrival observed ask, and `ask <= buy_limit`
- sell fill price = post-arrival observed bid, and `bid >= sell_limit`
- no fill from a pre-submit or pre-arrival quote
- latency/admission eligibility required
- displayed size must be present and is consumed once
- reobservation of unchanged liquidity does not replenish consumed size
- explicit no-fill, timeout, partial, and unresolved exit

### 5.6 Unpromoted research/paper policy

`research_paper_v1` is the frozen ex-ante rule. It is distinct from validated production ranking and from real money.

It may later emit `RESEARCH_PAPER_CANDIDATE` on permitted real observations with simulated capital before demonstrated edge. Missing inputs still abstain. Calibrated probabilities and promotion are forbidden.

Production `ranking_score` stays unset until empirical validation. The research tie-break in the policy is not a validated ranking.

Every candidate and rejection is logged. A no-trade outcome is valid.

### 5.7 Exact replay

Replay and later paper/shadow call the same strategy and fill modules. Exact replay requires recorded arrivals, decision frames, membership, and availability. Missing sequences invalidate. No lookahead. No silent fill-in.

### 5.8 Walk-forward and empirical criteria

Chronological session splits. No random splits. Final holdout is fixed before scoring claims.

Adjacent folds purge overlapping label and holding horizons.

Engineering ACCEPT may report:

- fixture replay/fill/policy tests passed
- prospective session count
- insufficient sample
- no promotion

Later scoring claims require the frozen policy, purged walk-forward, fixed holdout, sample-size and uncertainty reporting, and independent empirical review. Phase 6 engineering does not wait for that sample.

### 5.9 Outputs

Synthetic rows stay labeled synthetic. Real derived rows require derived-use authorization. Real persistence stays default-deny at merge.

---

## 6. Modules

No new third-party dependency.

```text
src/optionsbeta/strategy/
  types.py
  costs.py
  fills.py          # conservative_limit_v1
  compare.py
  score.py
  policy.py         # research_paper_v1
  entry.py
  exit.py
  replay.py
  walkforward.py
  ownership.py
```

```yaml
strategy:
  enabled: false
  policy: research_paper_v1
  fill_model: conservative_limit_v1
  cost_assumption_version: null
  request_max_age_ms: 2000
```

---

## 7. Sequence after plan ACCEPT

Owner engineering authorization required. G1 and collection sessions are not required for engineering.

| Subphase | Work | Evidence |
|---|---|---|
| 6A | Types, default-off config, ownership consumption | Collision tests; defaults unchanged |
| 6B | `conservative_limit_v1` and fail-closed costs on labeled fixtures | Limits, post-arrival quotes, latency, size consumption, timeout, partial, unresolved exit |
| 6C | Exact as-of replay with recorded frames/arrivals/membership | Missing sequence invalidates; no lookahead |
| 6D | Direct Chronos vs structural CRR vs baselines | Identity-bound; no averaging |
| 6E | `research_paper_v1` candidates, abstention, entry/exit | Frozen formula; missing inputs abstain; all rejections logged |
| 6F | Walk-forward harness and insufficient-real-data report | Purged horizons; fixed holdout; no promotion claim |
| 6G | Spread/latency/delay/cost stresses | No frequency optimization |
| 6H | Cumulative regression and independent engineering review | Phase 0–5 gates preserved |

Phase 7 engineering may start after Phase 6 engineering ACCEPT. It does not wait for empirical promotion.

---

## 8. Acceptance criteria

Engineering ACCEPT requires the frozen policy, causal fill contract, exact replay, abstention, fixture evidence, and an insufficient-real-data report if no permitted sample exists.

Not engineering ACCEPT: a synthetic profit described as edge, tick/bar fills, validated ranking without evidence, paper/live order activation, or G1 claims without recorded evidence.

Empirical promotion is a later review. It is not Phase 6 engineering completion.

---

## 9. Validation

Plan: lock check, offline suite, scan, defaults unchanged. Later implementation adds the weighted suite.

---

## 10. Stop conditions

Stop if fills would use pre-arrival quotes or ignore limits/liquidity, if fees/rates would be invented, if replay would look ahead, if engineering ACCEPT would be blocked on months of data, or if any path would submit a live order or promote the unpromoted policy.

No Phase 6 implementation in this plan PR.
