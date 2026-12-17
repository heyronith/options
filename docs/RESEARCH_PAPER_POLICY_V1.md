# Research paper policy v1 — unpromoted

**Policy id:** `research_paper_v1`  
**Status:** proposed for independent plan review and owner approval. Not implemented. Not a validated production ranking. Not real money.  
**Fill model:** `conservative_limit_v1`  
**Cost assumption:** fail-closed; no invented fees.  
**Purpose:** a deterministic, frozen research rule that can paper-trade on simulated capital and permitted observations before profitability is established.

This policy generates forward evidence. It does not claim edge, calibrated expected P&L, or promotion. Missing inputs abstain. Changing any bound, proxy, horizon rule, fee version, fill model, or tie-break creates a new policy version and starts a new frozen sample.

---

## 1. Separation from validated production ranking

| Layer | Status under `research_paper_v1` |
|---|---|
| Engineering acceptance | Phase 6/7/8 may be accepted on labeled fixtures and an insufficient-real-data report |
| Unpromoted research/paper | This policy may emit `RESEARCH_PAPER_CANDIDATE` and later paper orders after engineering ACCEPT, permitted data, and per-session owner authorization |
| Validated production ranking | `ranking_score` stays unset until a later independent empirical review |
| Real money | Forbidden in V1 |

Paper trades under this policy are research outcomes. They are not evidence of a promoted strategy.

---

## 2. Frozen ex-ante formula

All comparisons use identity-bound values known at the decision cutoff. No lookahead.

### 2.1 Required inputs, else `ABSTAIN`

- complete unexpired forecast batch within the 2 s gate
- consumable CRR pricing batch; diagnostic batches excluded
- V1 dividend eligibility
- dated AAPL monthly contract with valid current session and terms
- two-sided contemporaneous bid/ask and displayed sizes
- observed IV when the structural or current-IV path is required
- versioned `risk_free_rate` and rate-assumption version; current default `null` abstains
- verified fee schedule and cost-assumption version; unknown fees abstain
- known simulated paper cash and settlement state
- one open position maximum, 5% full-premium cap, 5% daily-loss cap
- observational freshness 2 s and skew 1 s; quote-change time is diagnostic only

Theoretical marks, last trade, candle close, and Chronos observed-mid are not executable prices.

### 2.2 Horizons and tie-break

Evaluate configured horizons `[60, 180, 300, 600, 900]` that do not extend past session close or the 900 s max hold.

If more than one contract/horizon remains eligible:

1. shortest horizon
2. smallest contemporaneous spread
3. lexicographic `instrument_id`

This order is a research tie-break. It is not a validated ranking score.

### 2.3 Disagreement bound

```text
disagreement = abs(direct_chronos_observed_mid - structural_crr_median_mark)
bound        = contemporaneous_ask - contemporaneous_bid
```

If `disagreement > bound`, abstain. The bound is a frozen research gate, not an estimated edge.

### 2.4 Candidate and entry

For each remaining contract/horizon:

```text
round_trip_fee_per_share = verified_round_trip_fees / multiplier
ask_plus_fees            = contemporaneous_ask + round_trip_fee_per_share
direct_clears            = direct_chronos_observed_mid >= ask_plus_fees
structural_clears        = structural_crr_median_mark >= ask_plus_fees
```

Both comparison paths must clear. The marks are uncalibrated sensitivity, not expected executable bids and not calibrated expected P&L.

If both clear and every gate in §2.1 passes:

- decision: `RESEARCH_PAPER_CANDIDATE`
- buy-to-open limit: contemporaneous ask at the decision cutoff
- `valid_until`: earlier of cutoff + 2000 ms and the session decision end
- research quantity: whole contracts under the 5% full-premium cap and known simulated settled cash
- `probability_of_profit`, P&L quantiles, expected shortfall, fill probability, calibration score, and `ranking_score` remain unset

An empty candidate set is valid. Do not widen limits, cheapen contracts, or relax the 2 s gate to force a candidate.

### 2.5 Exit

On each later complete decision frame, request a sell-to-close when any condition holds:

- `TIME_LIMIT`: holding seconds ≥ min(entry horizon, 900)
- `SESSION_CLOSE`: session decision end reached
- `RISK_LIMIT`: daily-loss or trade-risk cap would be breached on executable-bid liquidation
- `FORECAST_REVERSAL` / `EDGE_DECAY`: a new complete batch no longer satisfies §2.4 for the held contract
- `EMERGENCY`: supervisor halt

Sell limit is the contemporaneous bid at the exit decision. If no contemporaneous bid exists, do not invent a liquidation. Record an unresolved exit, halt new entries, and reconcile.

No overnight intent is a design rule. It is not a guarantee of successful liquidation.

---

## 3. Causal fill contract `conservative_limit_v1`

A paper or research fill requires a LIMIT order, a post-arrival observation, displayed size, and unused liquidity.

1. Persist the order intent, limit price, and reservation before simulated submission.
2. Simulated arrival is `submit_ns + latency_ns`. Latency is versioned. Tests cover zero delay and stressed delay.
3. A fill observation must be admitted after arrival: HTTP uses request-start `request_ns >= arrival_ns`; streams use receipt plus provider-event lag. Pre-submit quotes cannot fill. Quote-change time is not arrival evidence.
4. Buy-to-open fill:
   - eligible only if the post-arrival book is fresh, two-sided, uncrossed, and has displayed ask size
   - `fill_price = observed_ask`
   - require `observed_ask >=` that observation’s ask by identity, and `observed_ask <= buy_limit`
5. Sell-to-close fill:
   - eligible only if the post-arrival book is fresh, two-sided, uncrossed, and has displayed bid size
   - `fill_price = observed_bid`
   - require `observed_bid <=` that observation’s bid by identity, and `observed_bid >= sell_limit`
6. Displayed size at an observation identity is consumed once. A partial fill consumes `min(remaining_qty, displayed_size)`. Residual quantity remains working until timeout or cancel.
7. A reobservation of unchanged BBO + `quote_time` does not replenish consumed size. A new source-change identity may present new displayed size.
8. Timeout, reject, stale/crossed/one-sided/missing-size books, and limit-not-marketable outcomes are explicit no-fills. A timeout is not a fill.
9. Mid, mark, last, close, and Chronos observed-mid never fill.
10. If an exit cannot fill before session end, record `unresolved_exit`. Do not force a synthetic flatten.

Without a post-arrival eligible book, the model returns `unfilled` / `no_quote_evidence`.

---

## 4. Logging and freeze

Before any forward sample:

- freeze `research_paper_v1`, `conservative_limit_v1`, fee version, latency version, and risk caps
- log every evaluated contract/horizon, abstention, rejection reason, candidate, paper intent, fill, no-fill, timeout, partial, and unresolved exit

A no-trade session is a valid outcome and must be reported.

---

## 5. What this policy does not authorize

- live orders or real broker submission
- calibrated probabilities
- strategy promotion
- automatic retraining or unvalidated policy changes
- fee or rate invention
- paper-loop activation without later engineering ACCEPT and owner authorization
