# Remaining architecture sequence — engineering, activation, evidence

**Status:** proposed with the consolidated remaining-architecture plan head. Not implementation authorization.

This sequence removes circular gates. Engineering acceptance does not wait for profitability, collection sessions, or G1 evidence. Collection and paper activation do not wait for demonstrated edge. Strategy promotion does not wait to start engineering.

December 17, 2026 remains the owner engineering target. It does not waive independent review, evidence, or per-session authorization.

---

## 1. Three distinct acceptance layers

| Layer | What it accepts | What it does not require |
|---|---|---|
| Engineering | Collector, ownership, scoring, fills, OMS, paper loop on labeled fixtures; insufficient-real-data report | G1 evidence, authenticated sessions, demonstrated edge |
| Activation | Exact implementation plus recorded evidence, then a separately authorized bounded session | Multi-session reliability or strategy promotion |
| Empirical strategy validation | Frozen `research_paper_v1` forward sample, walk-forward report, later Phase 9 review | A next-day profitability claim |

Phase 7 engineering waits for Phase 6 **engineering** ACCEPT, not demonstrated edge. Phase 8 engineering waits for Phase 7 engineering ACCEPT and ownership interfaces, not a real-quote session. A real session is not required before permission to start that session.

---

## 2. Ordered gates

```text
consolidated plan ACCEPT
  → owner authorization to implement remaining engineering

Workstream A engineering (fixtures / default-deny)
  → independent collector/ownership engineering ACCEPT
Phase 6 engineering (fixtures, causal fills, frozen research_paper_v1, insufficient-data report)
  → independent Phase 6 engineering ACCEPT
Phase 7 engineering (simulated $100 paper ledger, mock/paper OMS)
  → independent Phase 7 engineering ACCEPT
Phase 8 engineering (fixture paper/shadow loop, reconciliation, safety, defaults)
  → independent Phase 8 engineering ACCEPT

owner supplies G1 evidence fields
  → evidence recorded outside git
  → independent evidence review
  → independent ACCEPT of the exact collector/persistence implementation
  → per-session owner authorization
  → first bounded read-only collection session
  → first-session acceptance

fee / rate / dividend / terms evidence recorded
clock and health gates pass
  → per-session owner authorization
  → first real-quote paper/shadow session
  → later multi-session evidence
  → empirical strategy review / Phase 9
```

G1 missing fields block **activation**, not engineering. Paper research under `research_paper_v1` may later run on permitted observations with simulated capital before edge is demonstrated. It still cannot start a real-quote session before the activation gates above.

---

## 3. Parallelism that remains safe

After consolidated plan ACCEPT and owner engineering authorization:

- Workstream A engineering and Phase 6 engineering may proceed in parallel
- Phase 7 waits for Phase 6 engineering ACCEPT
- Phase 8 waits for Phase 7 engineering ACCEPT
- Evidence recording may proceed whenever the owner supplies fields; it is independent of fixture engineering
- Collection and real-quote paper sessions remain per-session and read-only for market data; paper orders stay simulated

No phase submits a live order. No phase enables R2 real objects. No phase fabricates historical quotes.

---

## 4. Review and merge

PRs #14–#17 duplicated overlapping documentation. This remaining-architecture head is the single review vehicle. Those PRs must not be merged independently. Merge of this head requires independent ACCEPT and explicit owner authorization.
