# Phase 8 plan — paper execution loop and shadow monitoring

**Status:** Phase 8 engineering HOLD [PR #23 comment 7811146145](https://github.com/heyronith/options/pull/23#issuecomment-7811146145) is corrected on `phase-08-integrated-dashboard` and submitted for independent re-review. Prior HOLD comments 7809891776, 7808807227, 7799831830, 7798024478 and 7797720572 remain part of this correction chain. Plan HOLD [PR #17 comment 7791191930](https://github.com/heyronith/options/pull/17#issuecomment-7791191930) was later superseded by remaining-architecture plan acceptance. Phase 7 engineering ACCEPT [PR #21 comment 7796516976](https://github.com/heyronith/options/pull/21#issuecomment-7796516976) and the owner's proceed instruction authorized this engineering start. Dashboard amendment ACCEPT [PR #22 comment 7794727792](https://github.com/heyronith/options/pull/22#issuecomment-7794727792) remains binding. This is not Phase 8 engineering ACCEPT, collection authorization, real-quote activation, or live trading. Real-source activation remains a later separate PR against accepted `main`.
**Dependencies:** Phase 7 engineering ACCEPT and ownership interfaces; Phase 6 `research_paper_v1` and `conservative_limit_v1`. Real-quote activation is a later gate.
**Sequence:** [docs/REMAINING_ARCHITECTURE_SEQUENCE.md](docs/REMAINING_ARCHITECTURE_SEQUENCE.md)
**Defaults:** offline/mock, paper/order/live submission disabled. Live trading stays outside V1.

This plan does not authorize live orders, real-money execution, unauthorized collection, R2, paid services, or Phase 9.

---

## 1. Why this phase

```text
permitted read-only observations or labeled fixtures
  → production forecast / pricing / research_paper_v1
  → Phase 7 risk and paper OMS
  → reconciliation
  → monitoring and safety supervisor
```

Shadow mode uses the same strategy interfaces as replay. Paper trades generate evidence. They do not claim edge.

---

## 2. Non-goals

- Live trading or real broker order submission.
- Claiming executable currency from observational pairs alone.
- Persistent collection without activation gates.
- Expanding beyond dated AAPL monthly without G5 review.
- Automatic retraining or unvalidated strategy changes.
- Forced liquidation on stale quotes.
- Certification from one session.
- Treating Phase 9 as a next-day profitability gate.
- Requiring a real session before engineering can be accepted.

---

## 3. Acceptance layers

| Layer | Requirement |
|---|---|
| Engineering ACCEPT | Fixture end-to-end paper/shadow loop, reconciliation, safety, defaults. No real session required |
| Real-quote activation | Accepted 3E/3F-real, fee/rate/dividend/terms evidence, clock/health gates, per-session owner authorization |
| First real-quote session | Separate authorized run after activation |
| Multi-session evidence | Later reliability/performance report; one session is not certification |
| Phase 9 | Subsequent independent evidence review |

Phase 8 engineering may proceed after Phase 7 engineering ACCEPT and ownership interfaces. A real session is not a prerequisite for permission to start that session.

---

## 4. Architecture

### 4.1 Same components as replay

The paper loop and shadow path call `research_paper_v1`, `conservative_limit_v1`, and Phase 7 OMS. A loop-specific strategy fork is forbidden.

Unpromoted paper research is distinct from validated strategy promotion. Simulated capital only.

### 4.2 Paper execution loop

- Committed mode remains `offline_replay`.
- Later local paper runs, after engineering ACCEPT and owner authorization, use paper/mock adapters only.
- No fill before simulated order arrival.
- No forced liquidation on stale quotes.
- Unresolved exits are recorded; new entries halt; state is reconciled.
- Reconciliation after restart, disconnect, duplicate events, partial fills, cancel/fill races, and emergency stop is mandatory before new entries.

### 4.3 Shadow trading

Shadow consumes a read-only stream and records what the unpromoted paper policy would have done. No live orders. Authenticated shadow still requires activation gates and per-session authorization. Git reports aggregates only.

### 4.4 Monitoring

Measure, do not assume:

- complete admitted frame → forecast → price → score → risk → paper OMS latency
- freshness at the final decision
- actual workload, resource use, and backpressure, including the writer
- queue backlog and dropped/coalesced data
- quote-change age as diagnostic only
- paper fill, reject, timeout, partial, and unresolved-exit rates
- risk rejects and abstentions
- supervisor transitions

Proposed architecture latency targets remain hypotheses until measured.

### 4.5 Safety

Disable entries on stale data, disconnect, unknown orders, model errors, clock skew, overflow, or risk breach. Do not blindly liquidate on stale quotes. No overnight intent. Session-end liquidation cannot be guaranteed.

---

## 5. Modules

The original paper-loop plan forbade new third-party dependencies. The independently accepted dashboard amendment later authorized a pinned local FastAPI and React/TypeScript stack. Paper-loop modules remain:

```text
src/optionsbeta/execution/paper_loop.py
src/optionsbeta/monitoring/health_monitor.py
src/optionsbeta/monitoring/latency_monitor.py
src/optionsbeta/monitoring/kill_switch.py
```

Reuse Phase 6 strategy modules and Phase 7 OMS/supervisor.

---

## 6. Sequence after plan ACCEPT

Engineering start requires consolidated plan ACCEPT, Phase 7 engineering ACCEPT, ownership interfaces, and owner authorization. Real-quote activation is later.

| Subphase | Work | Evidence |
|---|---|---|
| 8A | Fixture paper loop using production strategy and OMS | Replay/paper decision identity on the same fixture |
| 8B | Restart and reconciliation | Duplicate, unknown, partial, cancel/fill race, unresolved exit |
| 8C | Default-off shadow path on fixtures | No live submit |
| 8D | End-to-end latency, freshness, writer backpressure | Measured values; negative outcomes recorded |
| 8E | Independent engineering review | Defaults off; no real session required |
| 8F | First real-quote paper/shadow session only after activation gates and per-session authorization | Aggregates only |
| 8G | Multi-session evidence if later authorized | Not certified from one session |

---

## 7. Acceptance criteria

Engineering ACCEPT: fixture end-to-end paper replay, reconciliation, no real orders, measured fixture latency, same strategy components, causal fills, abstention, and risk veto.

Not accepted: live order path, one session as production reliability, observational freshness as executable currency, paper P&L as live performance, or engineering blocked on a real session.

---

## 8. Validation

Plan: offline suite plus scan. Later engineering adds paper-loop, reconciliation, and monitoring tests plus the weighted suite. Authenticated sessions are recorded separately after activation.

---

## 9. Stop conditions

Stop if Phase 7 engineering is not accepted, if real-quote activation would skip 3E/3F-real or per-session authorization, if fills would occur before simulated arrival, or if any path would submit a live order.

Phase 8 engineering is now submitted for independent review. Phase 9 remains a later evidence review.
