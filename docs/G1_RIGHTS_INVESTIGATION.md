# G1 — Market-data retention and usage rights investigation (public docs)

**Date:** 2026-12-15  
**Scope:** Public official documentation only. No Webull support contact. No credentials. No authenticated API calls. No real market-data persistence.  
**Status:** Public-doc investigation remains **insufficient**. Owner confirmation on 2026-12-16 reopened 3E evidence recording from owner-supplied documents. **G1 is not satisfied.** Real persistence remains default-deny. Missing G1 fields block activation, not fixture engineering. Do not invent exhibit language. Do not contact Webull. See [OWNER_AUTHORIZATION_2026-12-16.md](OWNER_AUTHORIZATION_2026-12-16.md).

This note supports the Phase 3 plan gate G1. It does **not** contain the unlock marker `G1_RIGHTS_EVIDENCE_RECORDED` and must not be used as a rights-evidence path for the fence.

## Sources reviewed

| Source | URL | Relevance |
|---|---|---|
| Webull Market Data API FAQ | https://developer.webull.com/apis/docs/market-data-api/faq/ | OpenAPI entitlements, non-display subscriptions, historical bar lookbacks, streaming non-retention after disconnect |
| Market data permissions (linked from FAQ) | https://developer.webull.com/apis/docs/market-data-api/faq/ (permissions table) | Nasdaq Basic / TotalView / OPRA Real-Time Non-Display requirements |
| Hosted Display Solution | https://developer.webull.com/apis/docs/market-data-api/hosted-display-solution/ | Redistribution / third-party display framework; Vendor of Record obligations |
| Webull Terms of Service (US page) | https://www.webull.com/protocol/webull_terms_of_service?hl=en | Broad IPR / no unauthorized copy, distribute, publish, transmit |
| Webull Terms (SG policy mirror, updated 2026-08-07) | https://www.webull.com.sg/policy?code=TERMS_OF_SERVICE&hl=en | Market data “as is”; exchange/third-party terms; no automated scraping without consent; API/algorithmic addenda |
| Cloudflare R2 pricing (for later G2 cost estimate only) | https://developers.cloudflare.com/r2/pricing/ | Official storage/ops rates; not a rights source |

## Findings (what public docs establish)

1. **OpenAPI market data is a separate non-display product.** App/desktop quote subscriptions do not grant OpenAPI access. US options require **OPRA Real-Time Non-Display** among other product subscriptions. An approved, funded brokerage account is required.
2. **Streaming messages are not stored or replayed by Webull after disconnect.** FAQ §16: after reconnect, refresh from the next `QUOTE` snapshot or REST — provider-side gap fill is not offered. That is a transport fact, not a license to retain client-side copies.
3. **Historical bars have documented lookbacks** (e.g. M1 up to 180 days; daily up to 5 years) but public FAQ text reviewed here does **not** grant a general right to archive, redistribute, or derive offline warehouses from OpenAPI snapshots/streams.
4. **Terms of Service IPR language** prohibits unauthorized use, copy, broadcast, dissemination, distribution, or publication of Webull contents. Market data must also follow third-party/exchange provider terms (ToS §4.5 SG mirror). Exact exchange exhibit language for OPRA/Nasdaq non-display **retention and derived use** is not reproduced in the OpenAPI FAQ pages reviewed.
5. **Hosted Display Solution** addresses redistribution to external subscribers under Distributor control, attribution, subscriber agreements, and reporting. It is not a private research warehouse license and is out of scope for this project’s local-only research design.
6. **PHASE0_AUDIT.md** already flagged that subscription price, retention, and use rights need account/vendor confirmation before collection or evaluation — still true.

## Explicitly unresolved (block G1)

| Question | Public-doc answer |
|---|---|
| May OpenAPI non-display option/equity quotes be retained on local disk for private research? | **Not affirmatively stated** in FAQ/ToS pages reviewed |
| May retained quotes be uploaded to private cloud object storage (R2)? | **Not affirmatively stated**; cloud adds further distribution/storage surface |
| May derived features/models be trained from retained OpenAPI data? | **Not affirmatively stated** |
| What is the OPRA/Nasdaq non-display exhibit language for this account? | **Not available** from public FAQ alone; requires account agreements / entitlement paperwork |
| Expiration / revocation of any retention permission | **Unknown** until written scope exists |

## Parallel work allowed now

- Synthetic-only storage foundation (3A–3D) and G2 synthetic R2 (3F-synth) are complete and remain default-disabled.
- Phase 4 planning/implementation, once independently accepted, uses synthetic data only. That work does **not** clear G1.
- Keep `allow_real_market_persistence: false` and empty `rights_evidence_path`.
- Owner may later supply written entitlement/agreement excerpts (redacted) for a scoped G1 evidence file containing `G1_RIGHTS_EVIDENCE_RECORDED` and `scope: ...` — only after independent review of that evidence. Until then, do not continue licensing investigation.

## Cost note (G2 planning only — not authorized)

Per [Cloudflare R2 pricing](https://developers.cloudflare.com/r2/pricing/) as of this investigation: Standard storage free tier 10 GB-month / 1M Class A / 10M Class B; paid Standard approximately **$0.015/GB-month** historically with announced path to **$0.0185/GB-month** for new subscriptions after 2027-01-01 (confirm on official page before G2). Class A **$4.50/million**, Class B **$0.36/million**, egress free. A small batched research corpus can fit the free tier; the ~$2/month figure remains a planning target, not a guarantee. **No bucket or credentials are authorized.**

## Conclusion

**G1 remains open.** Public documentation reviewed to date is insufficient to authorize real market-data persistence locally or in R2. Do not contact Webull without an explicit owner request. Do not treat synthetic foundation completion, 3F-synth acceptance, or Phase 4 synthetic forecasting as rights clearance. Further investigation is paused by owner instruction.
