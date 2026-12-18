# Phase 8 dashboard plan amendment — local operator interface

**Status:** independently ACCEPTED at exact head `6566372db32748026dde002b5f8cfa85144d325a` ([PR #22 comment 7794727792](https://github.com/heyronith/options/pull/22#issuecomment-7794727792)) and merged as `f86fd440608a1b282fc2f6f5511cef386f7a5988`. Binding implementation clarifications from that ACCEPT remain in force. Phase 7 engineering ACCEPT and the owner's proceed instruction now authorize dashboard engineering as part of Phase 8. Dashboard engineering is submitted for independent review. This is not Phase 8 engineering ACCEPT, collection authorization, or permission to trade.
**Dependencies:** Phase 7 engineering ACCEPT before any dashboard implementation; existing Phase 8 paper/shadow plan in [PHASE8_PLAN.md](PHASE8_PLAN.md); Workstream A ownership; `research_paper_v1` and `conservative_limit_v1`.
**Owner instruction:** 2026-12-16 session authorization to prepare this amendment in parallel with Phase 7 engineering.
**Defaults:** offline/mock. Paper/order/live submission disabled. Collection and real persistence disabled. Local hosting only.

This amendment adds a local operator dashboard to the accepted Phase 8 paper/shadow architecture. It does not replace Phase 8 loop, reconciliation, or safety requirements. Phase 8 engineering still waits for Phase 7 engineering ACCEPT and a later owner implementation authorization after this amendment is independently accepted.

---

## 1. Why this amendment

The owner requires a production-grade personal trading interface for the MacBook. The dashboard is an observer and command surface over authoritative backend state. It is not a second trading engine.

```text
authoritative backend snapshot / journal
  → local FastAPI read model
  → REST commands validated by the same Phase 7 risk and session gates
  → WebSocket state updates
  → React/TypeScript operator views
```

The trading engine continues if the dashboard is absent, stale, or crashed. Dashboard unavailability is an operator-visibility fault, not a reason to invent state or bypass risk.

---

## 2. Non-goals

- Cloud hosting, public internet exposure, or multi-user access.
- Duplicating `research_paper_v1`, fill, risk, OMS, or supervisor logic in the frontend.
- Letting the dashboard write capital, orders, or positions except through backend commands.
- Blocking the quote/order hot path on HTTP, WebSocket, or UI rendering.
- Real orders, unauthorized collection, or real market-data persistence.
- Using observational freshness as executable currency.
- Treating dashboard P&L as live performance or demonstrated edge.
- Adding runtime LLMs, agents, or paid inference.

---

## 3. Proposed local stack

These dependencies are proposed for later implementation review. They are not added by this plan PR.

| Layer | Proposal | Constraint |
|---|---|---|
| Frontend | React and TypeScript | Local static build; no trading logic |
| Backend interface | FastAPI | Read model plus command validation adapter |
| Transport | REST commands and WebSocket updates | Localhost bind by default |
| Hosting | Local MacBook process | No cloud requirement |
| State | Existing SQLite journal, Phase 7 snapshots, health snapshots | Backend remains authoritative |

Implementation, if later authorized, must pin exact versions, licenses, and ARM64 compatibility before adding packages. No dependency is added until that review.

---

## 4. Authoritative state and command path

### 4.1 Read model

The backend publishes an immutable dashboard snapshot derived from:

- Phase 7 ledger, reservations, orders, fills, positions, settlement, and daily risk
- session configuration version and audit trail
- supervisor state and blocking reasons
- market-data health, completeness, freshness, latency, and entitlement status
- forecast, pricing, storage, and hardware health
- paper-loop activity and unresolved exposure

The frontend renders that snapshot. It does not recompute size, eligibility, fills, or P&L from local copies of quotes.

### 4.2 Commands

REST commands may request:

- session configuration changes
- trading start
- graceful stop
- emergency stop

Every command is validated by the existing session-config and risk gates. Invalid, stale, or unauthorized commands fail closed. The dashboard cannot raise caps above the binding 5%/5% limits, enable live orders, or persist real market data.

### 4.3 Isolation

- Dashboard I/O stays off the quote/order hot path.
- Slow or disconnected browsers cannot stall risk or OMS handling.
- WebSocket fan-out uses bounded queues and drops or coalesces UI updates with explicit gap/status flags.
- A crashed dashboard process does not cancel working paper orders or release reservations.

---

## 5. Operator views

### 5.1 Persistent health status bar

Always visible:

- operating mode
- supervisor state
- trading readiness
- blocking reasons
- last authoritative snapshot time
- dashboard connection state

Readiness is explicit: `READY`, `NOT_READY`, or `HALTED`, plus the backend reasons. The UI does not infer readiness from a green quote.

### 5.2 Capital, risk, and session controls

Display and command:

- daily allocated trading capital
- settled cash, reserved cash, unsettled proceeds
- maximum risk per trade and remaining trade budget
- maximum daily loss and current daily loss
- optional daily net realized profit target and whether new entries are stopped
- trading start, graceful stop, emergency stop
- session config version and last audited change

Profit-target and stop controls never force entries or synthetic exits.

### 5.3 Positions, orders, P&L, and activity

Display backend values only:

- open and unresolved positions, quantity, VWAP/consideration, fill identities
- working, partial, canceled, rejected, and UNKNOWN orders
- realized closed-trade P&L subtotal, fees, and unresolved exposure counted separately
- trading activity log: candidates, rejects, reservations, fills, timeouts, unresolved exits, supervisor transitions

Unavailable metrics stay unavailable. They are not shown as zero.

### 5.4 Webull data connectivity

Detailed monitoring, labeled by source of truth:

- transport health versus usable pair
- entitlement status as currently known; unknown entitlement is not treated as granted
- completeness of admitted frames, gaps, drops, and reconnect generation
- observational freshness 2 s and observational skew 1 s
- HTTP request-start age versus stream receipt age
- quote-change age as diagnostic only
- latency: request start, receipt, availability, processing
- clock uncertainty bound 150 ms

Successful HTTP is not displayed as provider-confirmed executable currency.

### 5.5 Model, storage, and hardware health

- Kronos, Chronos-2, and CRR worker health, publication age, and fail-closed errors
- storage writer occupancy, journal durability, and rights-fence denials
- local CPU/MPS/RAM pressure as measured, not assumed
- no raw restricted market data in logs or screenshots committed to git

---

## 6. Phase 9 dashboard views

Phase 9 remains an evidence review. This amendment adds local dashboard views for that review; it does not convert Phase 9 into a profitability gate.

Required views, using backend-computed metrics only:

- forecast accuracy and mark error, with missing labels left unset
- profitability from realized closed trades, with unavailable baseline null
- drawdown
- execution quality: fill, partial, timeout, reject, unresolved, and latency
- strategy performance versus frozen walk-forward protocol, including insufficient-sample status

Synthetic profit is not edge. One session is not certification.

---

## 7. Sequence after plan ACCEPT

| Step | Work | Gate |
|---|---|---|
| 8-plan-dashboard | This amendment | Independent plan review |
| 7 engineering ACCEPT | Phase 7 OMS/ledger | Required before dashboard implementation |
| Owner implementation authorization | Dashboard engineering | After plan ACCEPT and Phase 7 ACCEPT |
| 8A–8E | Existing paper/shadow loop plus dashboard on fixtures | Engineering ACCEPT; no real session required |
| Real-quote activation | Later per-session authorization | G1, fees, clock, health, collection gates |

Dashboard engineering is now submitted with the Phase 8 implementation pull request.

---

## 8. Acceptance criteria for later engineering

Engineering ACCEPT of the dashboard, if later implemented, requires:

- frontend consumes backend snapshots only
- REST commands cannot bypass session or risk gates
- WebSocket/UI failure does not block the engine
- health bar, readiness, and blocking reasons match backend state
- Webull connectivity view separates transport, observational freshness, diagnostic quote-change age, and entitlement
- local-only hosting
- defaults remain offline/mock with submission and real persistence off

Not accepted: duplicated trading logic, UI-side risk overrides, cloud hosting requirement, live orders, or dashboard P&L presented as proven performance.

---

## 9. Validation

Plan review: documentation, offline suite, and scan. Later implementation adds fixture API/UI tests, command fail-closed tests, and hot-path isolation tests. Authenticated Webull collection is not required for plan review.

---

## 10. Stop conditions

Stop if Phase 7 engineering is not accepted, if the dashboard would own capital or order state, if FastAPI/React versions are unverified, if any path would enable live orders or unauthorized persistence, or if UI work would block the trading engine.
