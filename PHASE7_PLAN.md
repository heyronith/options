# Phase 7 plan — simulated paper ledger, risk gates, paper order lifecycle

**Status:** independently accepted as a plan at [PR #16 comment 7791191382](https://github.com/heyronith/options/pull/16#issuecomment-7791191382) on exact head `b045b35b333dcce5dde17166b01942d48da95b19`, subject to binding conditions. This consolidated revision records those conditions. Implementation is not authorized until this consolidated head is independently accepted and the owner authorizes implementation.
**Dependencies:** Phase 6 **engineering** ACCEPT, not demonstrated edge; Workstream A ownership engineering; `research_paper_v1` and `conservative_limit_v1`.
**Sequence:** [docs/REMAINING_ARCHITECTURE_SEQUENCE.md](docs/REMAINING_ARCHITECTURE_SEQUENCE.md)
**Defaults:** offline/mock, order submission disabled, live trading disabled. Risk caps 5%/5%, one position, settled cash, no leverage, long calls/puts, no overnight by design.

This plan does not authorize live orders, real-money execution, paper-loop activation, R2, or Phase 8 implementation.

---

## 1. Why this phase

```text
research_paper_v1 decision
  → capital and risk veto
  → atomic reservation
  → paper/mock order lifecycle
  → position manager
  → safety supervisor
```

Phase 7 implements that core against an internal paper/mock adapter. It never routes to a live broker.

---

## 2. Non-goals

- Live order submission or live-mode enablement.
- Phase 8 loop or shadow activation.
- Real Webull order APIs, including configuration mistakes.
- Broker-balance accounting. The paper ledger is simulated.
- Forced synthetic exits or guaranteed session-end liquidation.
- Weakening 5% full-premium or daily-loss caps.
- Inventing fees, settlement, or cash.
- Waiting for demonstrated edge before engineering ACCEPT.

---

## 3. Binding conditions

| Condition | Requirement |
|---|---|
| Phase 6 | Implementation waits for Phase 6 engineering ACCEPT, not empirical promotion |
| Policy/fills | Reuse `research_paper_v1` and `conservative_limit_v1` |
| Paper ledger | Initialize simulated `$100`. Do not use broker balances |
| Settlement | Settlement calendar and settlement-event semantics are explicit and tested |
| Fee reserves | Reserve verified fees with premium; unknown fees freeze entry |
| Daily risk | Realized and unrealized daily risk are tracked across restart boundaries |
| Unknown state | Unknown settlement or failed reconciliation freezes new entries |
| Paper switch | `paper_submission_enabled` is separate from live routing |
| Adapter | Paper adapter cannot invoke real Webull submission |
| Caps | Preserve 5% full premium and 5% daily-loss caps |

---

## 4. Architecture

### 4.1 Authoritative writer

One process owns the operational SQLite journal and capital ledger. Persist intent and reservation before any simulated side effect. Restart reconstructs reservations, orders, positions, settlement events, and daily risk. Unknown state fails closed.

### 4.2 Capital and risk

```text
size = floor(min(simulated settled cash, remaining trade risk budget, remaining daily risk capacity) / all-in max cost per contract)
```

Maximum exposure includes full premium and verified fee reserves. Cash-account proceeds are not instantly reusable. Reject stale inputs, expired decisions, unknown cash, unknown fees, unknown settlement, and any open or pending position when `max_open_positions=1`. Never release funds solely because of a timeout.

### 4.3 Order lifecycle

States: `CREATED`, `RISK_APPROVED`, `SUBMITTING`, `ACKNOWLEDGED`, `WORKING`, `PARTIALLY_FILLED`, `FILLED`, `CANCEL_PENDING`, `CANCELED`, `REJECTED`, `UNKNOWN`.

- stable client order IDs, idempotency, atomic transitions
- LIMIT price required
- timeout is not failure and is not a fill
- cancel/fill races and `UNKNOWN` reconcile before releasing residual reservations
- partial fills conserve remaining quantity and reserved capital
- closing actions cannot increase exposure
- fills follow `conservative_limit_v1`: no fill before simulated arrival; post-arrival books only

Committed config keeps `order_submission_enabled=false`, `live_trading_enabled=false`, and proposed `paper_submission_enabled=false`. Tests use an explicit paper/mock adapter.

### 4.4 Position manager

Track simulated fills, not intents. Exit evaluation reuses `research_paper_v1`. No guaranteed exit price. If session end arrives without a fill, record an unresolved position, halt new entries, and reconcile. Do not force a synthetic flatten. Stale quotes disable entries and do not blindly liquidate.

### 4.5 Safety supervisor

States: `STARTING`, `WARMING_UP`, `READY`, `TRADING` (paper only, later Phase 8 activation), `DEGRADED`, `HALTED`, `RECONCILING`.

Disable entries on stale data, disconnect, unknown orders, model errors, clock skew, overflow, unknown settlement, or risk breach. Committed runtime stays out of `TRADING`.

---

## 5. Modules

No new third-party dependency.

```text
src/optionsbeta/risk/capital_ledger.py
src/optionsbeta/risk/position_sizer.py
src/optionsbeta/risk/exposure_limits.py
src/optionsbeta/risk/risk_engine.py
src/optionsbeta/execution/order_manager.py
src/optionsbeta/execution/order_state_machine.py
src/optionsbeta/execution/position_manager.py
src/optionsbeta/execution/execution_policy.py
src/optionsbeta/execution/paper_adapter.py
src/optionsbeta/monitoring/safety_supervisor.py
```

```yaml
execution:
  max_holding_seconds: 900
  order_timeout_seconds: 5
  entry_order_type: LIMIT
  paper_submission_enabled: false
  order_submission_enabled: false
  live_trading_enabled: false
```

---

## 6. Sequence after plan ACCEPT

Start only after consolidated plan ACCEPT, Phase 6 engineering ACCEPT, ownership engineering, and owner authorization.

| Subphase | Work | Evidence |
|---|---|---|
| 7A | Simulated `$100` ledger, settlement events, restart recovery | Crash after persist reconstructs reservations and daily risk |
| 7B | Whole-contract sizer and risk veto | Unknown cash/fees/settlement freeze entry; 5%/5% caps |
| 7C | Paper/mock state machine | Idempotency, limits, timeout, reject, partial reserve conservation, cancel/fill race, UNKNOWN |
| 7D | Position manager with causal fills | No pre-arrival fill; unresolved end-of-session position recorded |
| 7E | Safety supervisor | Halt on disconnect, overflow, clock skew, unknown orders/settlement |
| 7F | Cumulative regression and independent engineering review | Live routing unreachable; paper switch default off |

---

## 7. Acceptance criteria

Engineering ACCEPT requires atomic reservations, settlement tests, race/recovery tests, causal paper fills, simulated ledger, unreachable live submit path, and preserved risk caps.

Not accepted: live broker routing, broker balances used as paper cash, timeout treated as cancel or fill, residual release on unknown status, forced synthetic exit, or engineering blocked on demonstrated edge.

---

## 8. Validation

Plan: existing offline suite plus scan. Later implementation adds the fault tests above and the weighted suite. No authenticated account or order calls for plan review.

---

## 9. Stop conditions

Stop if Phase 6 engineering interfaces are not accepted, if fees/settlement would be invented, if a paper adapter can reach real Webull submission, or if any path would enable live orders.

No Phase 7 implementation in this plan PR.
