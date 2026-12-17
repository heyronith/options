# Phase 8 plan — paper execution loop and shadow monitoring

**Status:** submitted for independent architectural review. This document is not that review. Implementation is not authorized until this plan, Phase 7 implementation, and the required Workstream A collection/ownership work are independently accepted, and the owner authorizes Phase 8 implementation.
**Dependencies:** Phase 7 paper/mock OMS, risk, and safety supervisor; Phase 6 production strategy components; 3F-real permitted observations for any real-quote shadow path; Phase 2 read-only market stream.
**Owner authorization:** [docs/OWNER_AUTHORIZATION_2026-12-16.md](docs/OWNER_AUTHORIZATION_2026-12-16.md). Planning in parallel is authorized. Implementation remains sequential after prior-phase ACCEPT.
**Defaults:** `offline_replay`, mock broker, order submission disabled, live trading disabled. Paper-loop activation is a later explicit owner action after Phase 8 ACCEPT, still with live trading disabled.

This plan does not authorize live orders, real-money execution, unauthorized collection, R2, paid services, or Phase 9.

Read-only source check: **2026-12-16**. No live stream session and no order calls.

---

## 1. Why this phase

Architecture requires the complete paper loop and a read-only shadow path:

```text
permitted read-only Webull observations
  → production forecast / pricing / strategy components
  → Phase 7 risk and paper OMS
  → reconciliation
  → monitoring and safety supervisor
```

Shadow mode uses the same strategy interfaces as replay. It does not submit live orders. Paper fills remain conservative bid/ask simulations.

---

## 2. Non-goals

- Live trading or real order submission.
- Claiming executable currency from observational pairs alone.
- Persistent collection without G1 evidence and per-session authorization.
- Expanding beyond reviewed dated AAPL monthly scope without G5 review.
- Automatic retraining or unvalidated strategy changes.
- Inventing fills, latency, costs, or reliability.
- Runtime agents or LLMs.
- Phase 9 live-capital decision.

---

## 3. Carry-forward gates

| Gate | Effect on Phase 8 |
|---|---|
| Phase 7 ACCEPT | Paper loop implementation waits for independently accepted OMS/risk/supervisor |
| 3E / 3F-real | Shadow persistence and real-quote paper evaluation wait for permitted retention |
| Per-session auth | Each authenticated Webull shadow session requires explicit owner approval |
| G3 | Paper/shadow fills use contemporaneous prospective BBO only |
| G4 | Observational 2 s / 1 s policy remains candidate; no provider-confirmed executable-currency claim |
| G5 | Stay inside reviewed AAPL monthly scope unless later reviewed |
| G6 | Sustained multi-session reliability is measured here; one session is not production certification |
| G7 | Live orders remain disabled. Paper risk monitoring is in scope; live trading is not |
| Fees / cash | Unknown fees or paper account state fail closed |

---

## 4. Architecture

### 4.1 Same components as replay

The paper loop and shadow path call the Phase 6 production scoring, ranking, entry, and exit components and the Phase 7 risk/OMS components. A loop-specific strategy fork is forbidden.

### 4.2 Paper execution loop

- Default committed mode remains `offline_replay`.
- A later local paper run, after ACCEPT and owner authorization, may use mock or paper adapters only.
- Order submission, if enabled for that local paper run, is paper/mock only. Live remains false.
- Conservative fills, verified costs, and risk caps bind every paper order.
- Reconciliation after restart, disconnect, duplicate events, partial fills, cancel/fill races, and emergency stop is mandatory before new entries.

### 4.3 Shadow trading

Shadow mode consumes a read-only market stream and records what the paper policy would have done. It does not send live orders. It may record paper intents locally. Authenticated shadow collection still requires per-session owner authorization. Shadow reports use aggregates in git; raw books stay local and ignored.

### 4.4 Monitoring

Record measured, not targeted, values:

- p50/p95/p99 pipeline latency
- queue backlog and dropped/coalesced data
- observational freshness/skew diagnostics
- quote-change age as diagnostic only
- paper fill rate, reject rate, timeout rate
- risk rejects and abstentions
- storage queue depth and worker failures
- supervisor state transitions

Proposed architecture latency targets remain hypotheses until measured.

### 4.5 Safety

Supervisor disables entries on stale data, disconnect, unknown orders, model errors, clock skew, overflow, or risk breach. It does not blindly liquidate on stale quotes. No overnight exposure by design. Liquidation at session end cannot be guaranteed.

---

## 5. Proposed modules

No new third-party dependency is proposed.

```text
src/optionsbeta/execution/paper_loop.py
src/optionsbeta/monitoring/health_monitor.py
src/optionsbeta/monitoring/latency_monitor.py
src/optionsbeta/monitoring/kill_switch.py
# reuse Phase 6 strategy modules and Phase 7 OMS/supervisor
```

Committed defaults stay orders/live/storage/real persistence off. Paper-loop enablement is local and owner-authorized after ACCEPT.

---

## 6. Implementation sequence after plan acceptance

Do not start until independent Phase 8 plan ACCEPT, Phase 7 implementation ACCEPT, required 3F-real ACCEPT for real-quote shadow, and explicit owner authorization.

| Subphase | Work | Evidence |
|---|---|---|
| 8A | Paper loop wiring using production strategy and OMS components | Replay/paper decision identity on the same fixture |
| 8B | Restart and reconciliation | Duplicate, unknown, partial, cancel/fill race recovery |
| 8C | Shadow read-only path, default-off | No live submit; session auth required for authenticated shadow |
| 8D | Monitoring and safety reports | Measured latency/costs/data-quality; negative outcomes recorded |
| 8E | Multi-session paper/shadow evidence if authorized sessions exist | Not certified from a single session |
| 8F | Cumulative regression, docs, independent review | Live trading remains disabled |

---

## 7. Acceptance criteria

- end-to-end paper replay
- reliable state reconciliation
- no real orders
- measured latency and costs
- risk and data-quality report
- same strategy components as Phase 6 replay
- conservative fills
- abstention and risk veto preserved

Not accepted:

- live order path
- one authorized session described as production reliability
- observational freshness described as executable currency
- paper PnL described as realized live performance

---

## 8. Validation

Plan-PR validation is the existing offline suite plus scan. Later implementation adds paper-loop, reconciliation, and monitoring tests, plus the weighted suite. Authenticated shadow sessions are recorded separately and only after per-session owner approval.

---

## 9. Stop conditions

Stop if Phase 7 is not accepted, if real-quote shadow would persist data without G1, if a session is requested without owner authorization, or if any path would submit a live order or enable live trading.

No Phase 8 implementation in this plan PR. Phase 9 remains a later independent review of whether further development is warranted. Live activation stays outside V1.
