# Phase 7 plan — capital ledger, risk gates, paper order lifecycle

**Status:** submitted for independent architectural review. This document is not that review. Implementation is not authorized until this plan, the Phase 6 plan, and the relevant Workstream A ownership work are independently accepted, and the owner authorizes Phase 7 implementation.
**Dependencies:** Phase 6 production opportunity, ranking, entry, and exit interfaces; exclusive storage-root ownership; SQLite operational journal from Phase 3; existing risk and execution defaults.
**Owner authorization:** [docs/OWNER_AUTHORIZATION_2026-12-16.md](docs/OWNER_AUTHORIZATION_2026-12-16.md). Planning in parallel is authorized. Implementation remains sequential after prior-phase ACCEPT.
**Defaults:** `offline_replay`, mock broker, order submission disabled, live trading disabled, storage/R2/real persistence off. Risk caps remain 5% / 5%, one open position, settled cash, no leverage, long calls/puts only, no overnight by design.

This plan does not authorize live orders, real-money execution, paper-loop activation, R2, real persistence by itself, or Phase 8 implementation.

Read-only source check: **2026-12-16**. No broker order calls, account queries, or fee invention.

---

## 1. Why this phase

Architecture requires a deterministic paper/mock execution core before a complete paper loop:

```text
Phase 6 opportunity / entry / exit research decision
  → capital and risk veto
  → atomic reservation
  → paper/mock order lifecycle
  → position manager
  → safety supervisor
```

Phase 7 implements that core against mock/paper adapters only. It never routes to a live broker.

---

## 2. Non-goals

- Live order submission or live-mode enablement.
- Phase 8 paper-loop or shadow-stream activation.
- Real Webull order APIs.
- Weakening risk limits, forcing trades, shorts, leverage, or overnight holds.
- Treating theoretical marks, mids, last trades, or candle closes as fills.
- Inventing settled cash, buying power, fees, or broker permissions.
- Automatic strategy changes from paper outcomes.
- Runtime agents or LLMs.
- Multiprocess capital writers. One authoritative order/capital writer per operational store.

---

## 3. Carry-forward gates

| Gate | Effect on Phase 7 |
|---|---|
| Phase 6 ACCEPT | Implementation waits for independently accepted Phase 6 production strategy interfaces |
| Exclusive writer | Operational SQLite and analytical roots remain single-writer |
| G1 / 3F-real | Paper OMS can be engineered on synthetic/mock state. Any real-quote paper path waits for permitted observations |
| Fees | Unknown or unverified Webull options fee schedule fail-closes sizing |
| Account state | Unknown settled cash, buying power, or positions fail closed. Starting $100 is research equity only when no reconciled paper account exists |
| G7 | Live risk monitoring remains a later gate. Phase 7 implements paper/mock safety, not live trading |
| Defaults | Orders and live stay disabled in committed YAML |

---

## 4. Architecture

### 4.1 Authoritative writer

One process owns the operational SQLite journal and the capital ledger. Persist intent and reservation before any simulated side effect. Restart reconstructs reservations, open orders, and positions from the journal. Unknown state fails closed.

### 4.2 Capital and risk

Deterministic independent veto. Whole-contract sizing:

```text
size = floor(min(available settled cash, remaining trade risk budget, remaining daily risk capacity) / all-in max cost per contract)
```

Maximum exposure includes full premium and verified costs. Stop execution is not assumed. Cash-account proceeds are not instantly reusable. Reject stale inputs, expired decisions, unknown cash, unknown fees, and any open or pending position when `max_open_positions=1`. Never release funds solely because of a timeout.

`AccountState` and `RiskDecision` follow architecture. `trading_enabled` remains false for any live path. Paper trading, when later activated in Phase 8, still uses these gates.

### 4.3 Order lifecycle

Paper/mock states:

`CREATED`, `RISK_APPROVED`, `SUBMITTING`, `ACKNOWLEDGED`, `WORKING`, `PARTIALLY_FILLED`, `FILLED`, `CANCEL_PENDING`, `CANCELED`, `REJECTED`, `UNKNOWN`.

Rules:

- stable client order IDs and deduplication
- persist before simulated submit
- timeout is not failure and is not a fill
- cancel/fill races and `UNKNOWN` reconcile before releasing residual reservations
- partial fills update remaining quantity and reserved capital atomically
- closing actions cannot increase exposure
- LIMIT is the default entry type
- `order_submission_enabled=false` in committed config; tests use an explicit mock adapter

Phase 7 fill simulation, when an order is working in mock/paper tests, uses the Phase 6 conservative bid/ask/size model. It does not invent a fill from a theoretical mark.

### 4.4 Position manager

Track simulated fills, not intents. Exit evaluation reuses Phase 6 exit policy. No guaranteed exit price. Session end, max hold 900 s, halt, and cash-ex-date ineligibility are first-class. Emergency flatten, if attempted, still requires a contemporaneous executable bid; stale quotes disable entries and do not blindly liquidate.

### 4.5 Safety supervisor

States: `STARTING`, `WARMING_UP`, `READY`, `TRADING` (paper only, and only after later Phase 8 activation), `DEGRADED`, `HALTED`, `RECONCILING`.

Disable entries on stale data, disconnect, unknown orders, model errors, clock skew, queue overflow, or risk breach. Phase 7 implements the state machine and tests. Committed runtime stays out of `TRADING`.

---

## 5. Proposed modules

No new third-party dependency is proposed.

```text
src/optionsbeta/risk/
  capital_ledger.py
  position_sizer.py
  exposure_limits.py
  risk_engine.py
src/optionsbeta/execution/
  order_manager.py
  order_state_machine.py
  position_manager.py
  execution_policy.py
src/optionsbeta/monitoring/
  safety_supervisor.py
src/optionsbeta/storage/
  sqlite_store.py          # extend operational tables; single writer
```

Config remains:

```yaml
execution:
  max_holding_seconds: 900
  order_timeout_seconds: 5
  entry_order_type: LIMIT
  order_submission_enabled: false
  live_trading_enabled: false
```

---

## 6. Implementation sequence after plan acceptance

Do not start until independent Phase 7 plan ACCEPT, Phase 6 implementation ACCEPT, and explicit owner authorization.

| Subphase | Work | Evidence |
|---|---|---|
| 7A | SQLite capital/order/position schema, single writer, restart recovery | Crash after persist-before-side-effect reconstructs reservations |
| 7B | Whole-contract sizer and risk veto | Unknown cash/fees, stale inputs, one-position cap, 5%/5% caps |
| 7C | Mock order state machine | Duplicate IDs, timeout, reject, partial fill, cancel/fill race, UNKNOWN |
| 7D | Position manager using Phase 6 exit policy and conservative fills | No exposure increase on close; stale quote disables entries |
| 7E | Safety supervisor paper/mock states | Halt on disconnect, overflow, clock skew, unknown orders |
| 7F | Cumulative regression, docs, independent review | Orders/live remain disabled in committed defaults |

---

## 7. Acceptance criteria

- atomic reservations, no overspend, no unsupported positions, no double orders
- settlement and race-condition tests
- recovery after failures
- conservative paper/mock fills only
- risk caps preserved
- live submission path absent or unreachable from committed defaults
- Phase 8 loop not activated by this phase

Not accepted:

- live broker routing
- invented fills or account balances
- timeout treated as cancel or fill
- residual reservation release on unknown status

---

## 8. Validation

Plan-PR validation is the existing offline suite plus scan. Later implementation adds the risk/OMS fault tests named above and the weighted suite. No authenticated account or order calls are required for plan review.

---

## 9. Stop conditions

Stop if Phase 6 interfaces are not accepted, if fees or cash cannot be represented without invention, if a second capital writer is required, or if any path would enable live orders.

No Phase 7 implementation in this plan PR.
