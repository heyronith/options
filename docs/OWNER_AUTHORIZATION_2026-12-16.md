# Owner authorization — revised development and validation strategy

**Date:** 2026-12-16  
**Source:** owner instruction in the active development session  
**Status:** recorded. This is owner sequencing authorization. It is not G1 evidence, independent review, implementation authorization, collection-session authorization, or permission to trade.

This file does **not** contain the marker `G1_RIGHTS_EVIDENCE_RECORDED`. It must not be used as a rights-evidence path for the fence.

---

## Owner decision

The owner approves:

1. Prospective forward testing instead of purchasing historical options quote data.
2. Targeted real-market data retention for private single-user research.
3. Reopening deferred Phase 3E and 3F-real planning and, after independent plan ACCEPT and later owner implementation authorization, their implementation.
4. Using accumulating prospective Webull observations as the validation dataset.
5. Completing remaining production architecture by 2026-12-17, subject to independent acceptance.

The owner also requires:

- final production implementations
- personal single-user architecture
- Webull exclusively
- M4 MacBook Air, 24 GB RAM
- Kronos-mini, Chronos-2, and CRR retained
- existing risk and freshness constraints preserved
- no autonomous runtime AI agents or LLM dependency
- no automatic model retraining or unvalidated strategy changes
- no real orders
- no unauthorized paid services
- no bypass of independent acceptance gates
- no fabricated historical quotes

A later owner instruction on 2026-12-16 requires an explicit unpromoted research/paper policy, separation of engineering acceptance from empirical strategy validation, corrected conservative fill semantics, removal of circular collection/forward-test gates, and consolidation of overlapping plan PRs.

---

## Licensing confirmation versus recorded G1 evidence

The owner confirmed that licensing is resolved for the purpose of reopening 3E and 3F-real.

That confirmation authorizes planning, fixture engineering, evidence recording, and later narrow unlock work. It does not by itself populate the G1 evidence-file contract in [G1_OWNER_EVIDENCE_PACKAGE.md](G1_OWNER_EVIDENCE_PACKAGE.md). Public FAQ and Terms of Service text remain insufficient. Redacted agreement excerpts stay outside git. This repository still has no owner-supplied `rights_evidence_path` file.

G1 missing fields block real-write **activation**. They do not block fixture-only parser, collector, ownership, or replay engineering.

Until the evidence file is recorded, independently reviewed, and owner-accepted:

- `allow_real_market_persistence` remains `false`
- `rights_evidence_path` remains empty
- `RightsFence` continues to deny `Provenance.REAL`
- no authenticated Webull collection for persistence occurs
- no real quote, candle, IV, or Greek row is written

3E must not invent products, feeds, retention windows, derived-use bounds, expiration, or agreement titles. Those fields are recorded only from owner-supplied redacted documents.

---

## Applicable conditions that bind even before the evidence file exists

| Condition | Recorded status |
|---|---|
| User / redistribution | Personal single-user private research. No redistribution, publication, or third-party display |
| Provider | Webull official OpenAPI/SDK only |
| Products required for the intended collection | US options require OPRA Real-Time Non-Display. Equity OpenAPI data requires the matching non-display entitlement. App quotes do not grant OpenAPI access. Exact entitled products for this account remain an evidence-file field |
| Feeds intended | OpenAPI HTTP option snapshots, HTTP/stock stream underlying quotes as already implemented, and documented underlying M1 candles. Historical option bars and ticks are not BBO |
| Sinks proposed for 3F-real | `local_parquet` only. R2 real objects remain closed. No new paid cloud service is authorized |
| Derived use proposed | Private research features, forecasts, pricing inputs, replay, and walk-forward evaluation. Automatic retraining is forbidden. Derived-use authorization remains an evidence-file field |
| Retention window | Not stated in this confirmation. 3E fail-closes until the evidence file records a window or `until_revoked` with `review_by_utc` |
| Session auth | Each authenticated collection or real-quote paper/shadow session still requires explicit owner approval |
| Secrets and raw data | `.env` stays ignored. Restricted market data is never committed. Git receives only redacted aggregates. Logs must not contain raw books |
| Orders | Paper research may later use simulated capital only. Real order submission is forbidden |
| Freshness | Candidate observational freshness 2 s and skew 1 s. Quote-change time is diagnostic. HTTP retrieval recency uses request-start age |
| Risk | Settled cash, no leverage, one open position, 5% trade and daily-loss caps, long calls/puts only, no overnight by design |

---

## What this authorization does not do

- It does not mark G1 satisfied.
- It does not authorize `allow_real_market_persistence: true`.
- It does not authorize R2, new paid data, or Webull support contact.
- It does not authorize authenticated collection before per-session approval.
- It does not treat historical Webull option ticks or bars as historical BBO.
- It does not authorize Phase 6/7/8 implementation before independent plan ACCEPT and owner implementation authorization.
- It does not authorize merge of any plan PR.
- It does not weaken the 2 s gate, risk caps, CRR cash-ex-date eligibility, or exclusive writer/catalog ownership.
- It does not treat `research_paper_v1` as a promoted strategy.
