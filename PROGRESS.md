# Project progress

## December 31, 2026 — HOLD 8264015814 corrections from exact `088229190546f567c69af6d47c82f18793025758`

Offline engineering only. Independent HOLD: [PR #29 comment 8264015814](https://github.com/heyronith/options/pull/29#issuecomment-8264015814). Base HOLD SHA `088229190546f567c69af6d47c82f18793025758`. Accepted preflight monotonic recovery, terminal/unknown classification, post-batch headroom, sliced atomic capture pumping, and prior capture/decision-budget/calendar were not reopened. Policy remains `monitoring_retention_v1_20261228`. Config digest remains `4f23fd248be754477e30727bb57a3365394ac7150365ea710cd38121eee7aa26`. Search version remains `discovery_search_v1_20261224`. Calendar remains `us_regular_session_calendar_v2_20261229`. Retry remains `preflight_retry_v3_20261231`. Refresh remains `postcompute_refresh_v2_20261231`. The 32-minute warmup, 5 s compute, 2 s / 1 s / 150 ms freshness, 35% spread, and $100 / 50% caps are unchanged. Models, discovery, retry, capture, and the completed 2027 calendar were not reopened. No authentication, paper order, live order, merge, or market-data persistence was started.

### Corrections

1. **Dispatch-time authorization (`webull_token_reuse_v4_20261231`).** After quota admission, the actual CONFIG/VERIFY/LOGIN operation is guarded immediately before dispatch. SDK executor admission uses the same stop, deadline, and pending-native-work check. A quota wait that returns after the grant cutoff or stop cannot dispatch before the 10 ms watchdog wakes.
2. **Child cancellation.** `_bounded_await` catches `BaseException`, including `asyncio.CancelledError`, and cancels/joins the child quota or HTTP task before re-raising. Challenge `asyncio.timeout` cannot leave a queued VERIFY child alive. No late dispatch and no new request after stop or timeout.
3. **Native HTTP and Keychain.** Already-dispatched SDK HTTP is tracked on native executor futures that survive loop close. Authorization fails closed and refuses restart until that uninterruptible work drains. Keychain uses a dedicated worker, not the default executor. Native SecItem/ctypes and already-sent HTTP are not claimed cancellable. The local Keychain must already be unlocked. Timed-out native work is bounded by tracking and fail-closed restart, not by a claimed hard elapsed bound.

### Validation

Offline only. Labeled gated fixtures. Not genuine Webull evidence and not paper GO.

```text
Targeted HOLD 8264015814:
4 passed in 0.60s

Related HOLD/auth/SDK/probe:
48 related tests plus the targeted HOLD tests passed in the focused suites.

Full locked CI pytest without OPTIONSBETA_FORECAST_WEIGHTS:
849 passed, 58 skipped, 2 warnings in 235.86s
uv lock --check --python 3.12.13 passed.
Offline mock defaults and $100 / 50% caps remain in force.
Dashboard: npm test 3 passed; npm run build succeeded.
```

Weighted one-contract refresh was not re-run in this correction. Prior weighted results remain author-reported fixture evidence, not sustained genuine-market evidence.

Implementation tip before this documentation commit: `b908c4f25b5b56c91335917c19635d91e08ab287`. The submitted review SHA is the branch HEAD that includes this record. This is not an independent ACCEPT and does not authorize authentication or paper trading.

### Next eligible session prerequisites

December 31, 2026 is a verified regular session. January 1, 2027 is closed. January 2–3 are weekend. The next eligible regular session is Monday 2027-01-04, 09:30–16:00 ET. T+1 from January 4 is January 5. The January 4 0–14 DTE window is 2027-01-04 through 2027-01-18; January 18 is a verified 2027 closure, and listed expiries still come from the actual chain.

This SHA is not paper GO. After independent ACCEPT of the exact corrected SHA, a fresh date- and SHA-bound owner grant is required before discovery, authentication, warmup, preflight, paper activation, or `trading_start`. Public recheck on 2026-12-31: fee assumption remains conservative simulated `$0.55` per side (Webull public pricing still lists $0 commission for U.S.-listed equity options; that page is not a verified actual fill fee); Treasury daily par yield 2026-12-30 1-month CMT 4.33% (continuous equivalent `0.042838`); 2026-12-31 CMT was not yet published; Apple latest declared dividend remains 2026-11-02 / record 2026-11-12 / `$0.27`. Operator verified-inputs binding for January 4 is still required. Offline host check: no operator process, no port 8787 listener, local Kronos-mini/Chronos-2 weights present.

## December 31, 2026 — HOLD 8263462951 corrections from exact `236a2333864a33cc87a83854fa966ccec8e514bb`

Offline engineering only. Independent HOLD: [PR #29 comment 8263462951](https://github.com/heyronith/options/pull/29#issuecomment-8263462951). Base HOLD SHA `236a2333864a33cc87a83854fa966ccec8e514bb`. Accepted scoped capture veto/exact observations and paired before/after decision-budget checks were not reopened. Policy remains `monitoring_retention_v1_20261228`. Config digest remains `4f23fd248be754477e30727bb57a3365394ac7150365ea710cd38121eee7aa26`. Search version remains `discovery_search_v1_20261224`. Calendar remains `us_regular_session_calendar_v2_20261229`. The 32-minute warmup, 5 s compute, 2 s / 1 s / 150 ms freshness, 35% spread, and $100 / 50% caps are unchanged. Models, discovery, and the completed 2027 calendar were not reopened. No authentication, paper order, live order, merge, or market-data persistence was started.

### Corrections

1. **Absolute authentication deadline (`webull_token_reuse_v3_20261231`).** Quota admission, CONFIG/VERIFY/LOGIN dispatch, challenge sleep, budget warmup, and Keychain load/save/clear share one remaining-grant and startup-stop envelope. A call cannot dispatch or be accepted after the grant cutoff. Keychain work is bounded by the remaining deadline; a timed-out local thread may still finish, but authorization does not continue or accept that late result. Secret mutation and NORMAL return are guarded. Ambiguous transport/401/417 still preserves a valid cache unless revocation is confirmed.
2. **Single preflight recovery deadline (`preflight_retry_v3_20261231`).** `retry_started` is set on the first recovery event and is not reset by an intermittent successful batch. The 120 s cap, 20-attempt cap, and 8 s headroom are rechecked after every batch, including the fifth, and after duplicate handling. Recoverable causes use an exact allowlist of actual observation, eligibility, membership, and budget-exhaustion reasons. Blank, unknown, mixed, and terminal faults fail closed, including when the epoch changes.
3. **Capture-future pumping.** `_capture_view` waits on the atomic runtime future in short slices and pumps independent safety, exit, and stop processing while the future is pending. Owner capture passes the same pump and stop callbacks through `wait_for_fresh_capture` and `capture_once`. A delayed capture cannot admit a stale entry.

### Validation

Offline only. Labeled gated fixtures. Not genuine Webull evidence and not paper GO.

```text
Targeted HOLD 8263462951:
10 passed in 2.79s

Related HOLD/retry/auth/refresh/calendar/runtime/integration:
43 related tests plus the 10 targeted tests passed in the focused suites.

Full locked CI pytest without OPTIONSBETA_FORECAST_WEIGHTS:
845 passed, 58 skipped, 2 warnings in 234.92s
uv lock --check --python 3.12.13 passed.
Offline mock defaults and $100 / 50% caps remain in force.
Dashboard: npm test 3 passed; npm run build succeeded.
```

Weighted one-contract refresh was not re-run in this correction. Prior weighted results remain author-reported fixture evidence, not sustained genuine-market evidence.

Implementation tip before this documentation commit: `958662e61584143a7b6b5f51906cebe8e524d13c`. The submitted review SHA is the branch HEAD that includes this record. This is not an independent ACCEPT and does not authorize authentication or paper trading.

### Next eligible session prerequisites

December 31, 2026 is a verified regular session. January 1, 2027 is closed. January 2–3 are weekend. The next eligible regular session is Monday 2027-01-04, 09:30–16:00 ET. T+1 from January 4 is January 5. The January 4 0–14 DTE window is 2027-01-04 through 2027-01-18; January 18 is a verified 2027 closure, and listed expiries still come from the actual chain.

This SHA is not paper GO. After independent ACCEPT of the exact corrected SHA, a fresh date- and SHA-bound owner grant is required before discovery, authentication, warmup, preflight, paper activation, or `trading_start`. Public recheck on 2026-12-31: fee assumption remains conservative simulated `$0.55` per side (Webull public pricing still lists $0 commission for U.S.-listed equity options; that page is not a verified actual fill fee); Treasury daily par yield 2026-12-30 1-month CMT 4.33% (continuous equivalent `0.042838`); 2026-12-31 CMT was not yet published; Apple latest declared dividend remains 2026-11-02 / record 2026-11-12 / `$0.27`. Operator verified-inputs binding for January 4 is still required. Offline host check: no operator process, no port 8787 listener, local Kronos-mini/Chronos-2 weights present.

## December 31, 2026 — HOLD 8263020648 corrections from exact `2b8ac538a837b719a730f5f978a5b1751a56f49b`

Offline engineering only. Independent HOLD: [PR #29 comment 8263020648](https://github.com/heyronith/options/pull/29#issuecomment-8263020648). Base HOLD SHA `2b8ac538a837b719a730f5f978a5b1751a56f49b`. Accepted fallback before that package remains `4e39f41bca1fe901b91cb17ab244fefa3a491155`. Policy remains `monitoring_retention_v1_20261228`. Config digest remains `4f23fd248be754477e30727bb57a3365394ac7150365ea710cd38121eee7aa26`. Search version remains `discovery_search_v1_20261224`. Calendar remains `us_regular_session_calendar_v2_20261229`. The 32-minute warmup, 5 s compute, 2 s / 1 s / 150 ms freshness, 35% spread, and $100 / 50% caps are unchanged. Models, discovery, and the completed 2027 calendar were not reopened. No authentication, paper order, live order, merge, or market-data persistence was started.

### Corrections

1. **Authoritative post-compute capture (`postcompute_refresh_v2_20261231`).** `RealRuntimeOwner` keeps the per-item admission epoch on `_ComputeItem`. When the source exposes `capture_postcompute_books`, scoring uses only that atomic capture. Failed, partial, timed-out, epoch/ready-set, source, clock, or auth capture produces no entry candidate and does not score retained owner-cache or admitted-frame books. Successful capture scores the exact immutable observations. Independent exit/safety pumping continues during waits.
2. **Original 5 s deadline.** `wait_for_fresh_capture` checks the paired original budget and 400 ms score/publication reserve before the first capture and after every attempt, including success. Capture/runtime futures are bounded by remaining budget minus reserve. Typed timeout/source/clock categories are preserved. No clock restamp or cache fallback.
3. **Bounded preflight retry (`preflight_retry_v2_20261231`).** Deadline, 8 s headroom, 20-attempt cap, and 120 s cap are enforced at the top of every batch loop and on missing sample, empty ready set, filter failure, epoch/set change, and recoverable scored failure. Terminal faults are handled before epoch-change continue. Recoverable reasons use an explicit allowlist. Duplicate arrivals stay distinct and do not increment the retry counter. Every attempt logs reason and success streak.
4. **Authentication deadline (`webull_token_reuse_v2_20261231`).** Session grant deadline and startup-stop cancellation bind config, Keychain, and HTTP. Challenge timeout is `min(295 s, remaining grant)`. Only documented `INVALID`/`EXPIRED` (or local expiry) may create a new token. Unknown status fails closed without create. Ambiguous transport/401/417 does not clear a valid cache unless revocation is confirmed (`INVALID_TOKEN` / `TOKEN_EXPIRED`). Account/app/environment binding is unchanged. Errors stay sanitized.

### Validation

Offline only. Labeled gated fixtures. Not genuine Webull evidence and not paper GO.

```text
Targeted HOLD 8263020648:
14 passed in 6.08s

Related refresh/retry/auth/calendar/runtime/evidence/integration:
90 passed, 9 skipped in 56.12s

Full locked CI pytest without OPTIONSBETA_FORECAST_WEIGHTS:
835 passed, 58 skipped, 2 warnings in 233.21s
uv lock --check --python 3.12.13 passed.
Offline mock defaults and $100 / 50% caps remain in force.
Dashboard: npm test 3 passed; npm run build succeeded.
```

Weighted one-contract refresh was not re-run in this correction. Prior weighted results remain author-reported fixture evidence, not sustained genuine-market evidence.

### Next eligible session prerequisites

December 31, 2026 is a verified regular session. January 1, 2027 is closed. January 2–3 are weekend. The next eligible regular session is Monday 2027-01-04, 09:30–16:00 ET. T+1 from January 4 is January 5. The January 4 0–14 DTE window is 2027-01-04 through 2027-01-18; January 18 is a verified 2027 closure, and listed expiries still come from the actual chain.

This SHA is not paper GO. After independent ACCEPT of the exact corrected SHA, a fresh date- and SHA-bound owner grant is required before discovery, authentication, warmup, preflight, paper activation, or `trading_start`. Public recheck on 2026-12-31: fee assumption remains conservative simulated `$0.55` per side (Webull public pricing still lists $0 commission for U.S.-listed equity options; that page is not a verified actual fill fee); Treasury daily par yield 2026-12-30 1-month CMT 4.33% (continuous equivalent `0.042838`); 2026-12-31 CMT was not yet published; Apple latest declared dividend remains 2026-11-02 / record 2026-11-12 / `$0.27`. Operator verified-inputs binding for January 4 is still required. Offline host check: no operator process, no port 8787 listener, local Kronos-mini/Chronos-2 weights present.

## December 29, 2026 — Phase 8 operational-readiness corrections, brief 8199168934 / authorization 8199260660

Offline engineering only. Base accepted SHA `4e39f41bca1fe901b91cb17ab244fefa3a491155`. Fallback `d70b1c91172da25fe26ffff7420b138f0e5dc7d8` is unchanged. Policy remains `monitoring_retention_v1_20261228`. Config digest remains `4f23fd248be754477e30727bb57a3365394ac7150365ea710cd38121eee7aa26`. Search version remains `discovery_search_v1_20261224`. The 32-minute warmup, 5 s compute, 2 s / 1 s / 150 ms freshness, 35% spread, and $100 / 50% caps are unchanged. No authentication, paper order, live order, merge, or market-data persistence was started.

Genuine Dec 29 grant 8197601948 at `4e39f41` reached discovery freeze of 5, session authentication, stable 5-member 32/32 READY, and a passing risk diagnostic. The first full-load batch then NO-GO'd: compute 3.67 s / 5 s, 0/5 post-compute capture, admission option 276.543 ms / underlying 141.974 ms, reported post-compute age 3948.153 ms from the admitted book. `_postcompute_refresh` returned no frame. `sample_cycle` can return `frame=None` when forecast freeze fails even if books exist. Preflight stopped on the first unsuccessful batch and later disconnect discarded in-memory warmup. That run is not paper GO.

### Isolated commits

| Delta | SHA |
| --- | --- |
| Verified 2027 sessions, expirations, and T+1 settlement | `4821107c2c699e1d503cf6793c7fd863f4c64578` |
| Secure Webull NORMAL token reuse | `1234269227ac3b76a5d4f523a1b5beeb207037b9` |
| Post-compute book synchronization and bounded preflight retry | `e2943219effa5193eea098a536a1c8fea10b3d9a` |
| Diagnostic recapture stays on the original admitted frame and 5 s budget | `2bd1ab1fcc8d781fb8110a6700a3b99eccd79e05` |

Implementation tip before this documentation commit: `2bd1ab1fcc8d781fb8110a6700a3b99eccd79e05`. The submitted review SHA is the branch HEAD that includes this record. This is not an independent ACCEPT and does not authorize authentication or paper trading.

### A. Production post-compute synchronization (`postcompute_refresh_v1_20261229`)

- Capture current option/underlying books, observed IV, screen/ready set, and the six-field continuity epoch from one owner-loop sample. Forecast reconstruction is not required.
- Preserve the original admitted request, cutoff, and timestamps. Do not restamp.
- Wait only for a later coherent poll while remaining budget can still cover the 0.5 s poll and a 400 ms score/publication reserve. Do not restart the 5 s clock or relax 2 s / 1 s / 150 ms.
- Distinguish unavailable book, stale books, observational skew, missing IV/size, eligibility/ready-set change, epoch change, source/clock/auth fault, and remaining-budget exhaustion.
- Failed artifacts separately label admission ages and refreshed ages. `postcompute_quote_age_ms` is null unless every contract was captured.
- Paper owner recaptures after compute through the same helper. Final submission still uses the existing drain/clock/veto path and does not recapture afterwards.
- Diagnostic recapture now reuses the admitted cycle frame and original admission clocks.

### B. Bounded same-process preflight retry (`preflight_retry_v1_20261229`)

- Recoverable observation, eligibility, or membership failures reset the consecutive five-batch streak and continue on fresh distinct arrivals.
- Warmup histories stay in the same routing-disabled process. Failed or duplicate arrivals are not counted as successes.
- Cap: 20 attempts or 120 s per ready period, whichever first, and always inside the hard deadline with 8 s headroom.
- Terminal authentication, authorization, clock, source, disconnect, stop, or insufficient-time faults fail closed.
- `_preflight_on_source` does not disconnect between retries. Exhaustion reports NO-GO.

### C. Secure token reuse (`webull_token_reuse_v1_20261229`)

Official sources reviewed 2026-12-29:
- https://developer.webull.com/apis/docs/authentication/token/
- https://developer.webull.com/apis/docs/faq/ (Q16–18)
- https://developer.webull.com/apis/docs/reference/check-token/

Pinned SDK is `webull-openapi-python-sdk==3.1.3`. This application does not use SDK `TokenManager` or `conf/token.txt`. Confirmed NORMAL tokens are stored in the macOS Keychain via Security.framework, service `com.optionsbeta.webull.session-token`, account `{environment}:{sha256(app_key)[:32]}`. Check Token reports status and `expires_at`. A still-valid cached NORMAL token is reused and is not recreated. Absent, expired, or invalid confirmed tokens cause one standard challenge. PENDING notifies immediately and is bounded to the 5-minute provider verification window. 401/417 stop with sanitized HTTP status and allowlisted category. Token storage is an authentication secret only and does not grant session or paper authorization. Connect still requires a date/SHA grant. CI injects `MemoryTokenStore` because Ubuntu has no Keychain.

### D. Verified 2027 calendar (`us_regular_session_calendar_v2_20261229`)

Official sources reviewed 2026-12-29:
- NYSE Holidays & Trading Hours: https://www.nyse.com/trade/hours-calendars
- Cboe US options hours: https://www.cboe.com/about/hours/us-options
- Cboe US equities hours: https://www.cboe.com/about/hours/
- OCC Infomemo #60537, 2027 Holiday and Expiration Schedule, dated 2026-12-15: https://infomemo.theocc.com/infomemos?number=60537

AAPL equity options use the product-specific regular session 09:30–16:00 ET. 2027 closed dates: Jan 1, Jan 18, Feb 15, Mar 26, May 31, Jun 18, Jul 5, Sep 6, Nov 25, Dec 24. 2027 early close: Nov 26 at 13:00 ET. 2027 has no published Dec 31 early close. DST uses `America/New_York` (2027-03-14 / 2027-11-07). OCC holidays match the equity closed dates. OCC banking holidays Columbus Day and Veterans Day are not equity closures. December 30 0–14 DTE window is 2026-12-30 through 2027-01-13. December 31 T+1 is 2027-01-04. Session search remains bounded to 10 days. Years outside 2026–2027 fail closed, including end-of-2027 next-session lookup. Actual chain expiry terms remain the source of listed contracts; this calendar does not invent weekly series.

Nasdaq Trader's holiday page did not respond during the 2026-12-29 review.

### Validation

Offline only.

```text
Targeted 8199168934 + related diagnostic/preflight/probe:
53 passed, 1 skipped in 49.56s

Weighted causal refresh, OPTIONSBETA_FORECAST_WEIGHTS=1:
1 passed in 5.52s
metrics: compute_and_queue_ms 608.586; refresh_wait_ms 3.802; refresh_attempts 1;
refreshed option/underlying age 199.352 ms; admission-to-publication 2307.211 ms;
completed_contracts 1; captured success True; live_routing False.
Labeled 1-contract synthetic fixture with causal 0.5 s arrivals during inference.
The refresh path delayed 2.2 s so admitted books aged past 2 s while remaining inside 5 s.
This is not a 5-contract genuine GO.

Weighted related suite, OPTIONSBETA_FORECAST_WEIGHTS=1:
167 passed in 213.67s

Full locked CI pytest without OPTIONSBETA_FORECAST_WEIGHTS:
821 passed, 58 skipped, 2 warnings in 227.67s
uv lock --check --python 3.12.13 passed.
Offline mock defaults and $100 / 50% caps remain in force.
Dashboard: npm test 3 passed; npm run build succeeded.
Index and reachable history scan passed.
```

A first weighted-refresh attempt hung during local weight load and was stopped; the immediate retry completed. Cause is not established.

### Remaining limitations

- Genuine Webull token reuse has not been verified live. First Darwin Keychain use may prompt. Ubuntu CI has no Keychain.
- Token reuse may reduce, not eliminate, in-app verification prompts.
- Weighted fixture is one labeled synthetic contract, not five-contract genuine-market preflight.
- Nasdaq holiday page remained unavailable.
- 2028 and later calendars remain unsupported.
- Observational pairs still do not prove provider-confirmed executable currency.
- December 30 genuine discovery/warmup/preflight still requires independent exact-SHA ACCEPT and a fresh date/SHA grant. Paper activation and `trading_start` require separate authorization on the same healthy process.
- Operator verified fee/rate/dividend inputs for December 30 are not yet bound. Public recheck notes: fee assumption remains `$0.55` per side; Treasury 1-month CMT on 2026-12-29 is 4.34% (continuous equivalent `0.042936`); Apple's latest declared dividend remains 2026-11-02 / record 2026-11-12 / `$0.27`, with no later declared dividend through the 2027-01-13 horizon.
- Offline host check: no operator process, local Kronos-mini/Chronos-2 weights present, Keychain available without reading a production token, December 30 is a verified regular session, live/order/paper submission remain disabled.

## December 29, 2026 — Bounded risk-diagnostic calendar correction, review comment 8195312394

**Genuine Dec 29 run (grant 8194061331, SHA `953b19c0ba70c92bc2a3d59551abd74fdde1cb5a`):** discovery froze five screened contracts. The continuous routing-disabled session authenticated, kept a stable five-member set, and reached 32/32 warmup READY. Immediately after READY, preflight exited `NO-GO` with `date value out of range`. That run is not paper GO. Discovery, membership stabilization, 32-minute warmup, 5 s compute, 2 s / 1 s / 150 ms freshness, 35% spread, and $100 / 50% caps are unchanged.

**Offline reproduction on exact `953b19c0`:** with a December 29 in-session clock, the gated December 18 fixture is expired, so `run_risk_diagnostic` starts `expiry = session_day + 3 days` (`2027-01-01`). `regular_session` returns `None` for every non-2026 date. The unbounded `while session is None: expiry += 1 day` loop then raises `OverflowError: date value out of range`. This is a local diagnostic/calendar boundary, not a quote or model-latency failure.

### Correction

- Replace the unbounded expiry walk with `select_diagnostic_expiry`: prefer a verified regular-session 3-DTE expiry inside 0–14 DTE; otherwise the next verified in-scope session; otherwise the latest remaining supported in-scope session with remaining horizon, including December 30/31 when valid.
- Fail closed with a sanitized `RiskDiagnostic` reason if no valid fixture expiry exists or the required T+1 settlement session is unsupported. The diagnostic is not skipped.
- Record stage, exception type, and code location on a failed preflight artifact. Traceback locals, secrets, market values, and instrument identifiers are omitted.
- Adjacent date searches: `sessions.next_regular_session` / `previous_regular_session` and `settlement.next_regular_session_day` are already bounded (10 days) and fail closed. No other unbounded calendar walk was found.

December 29 itself does **not** require a 2027 calendar: T+1 settlement is December 30, and the selected fixture expiry is December 31, both verified 2026 regular sessions. Before year rollover, verified 2027 session holidays/early closes, 0–14 DTE expiry coverage, and T+1 settlement across December 31 → January 2027 must be reviewed. This correction does not invent 2027 holidays or treat an unsupported session as tradable. December 31 diagnostics fail closed because the next settlement session is outside the verified 2026 calendar.

### Validation

Offline only. No authentication, paper order, live order, merge, or market-data persistence.

```text
Reproduction on 953b19c0, Dec 29 11:00 ET:
OverflowError: date value out of range

After correction, Dec 29 approved-cost diagnostic:
expiry 2026-12-31; exercised/passed/positive_approved true; four negatives rejected

Targeted tests:
tests/test_review_8195312394_calendar.py
tests/test_audit_7820974049.py::test_risk_diagnostic_exercises_positive_and_negative_paths
tests/test_review_7876059189_evidence.py
tests/test_review_8164622963_integration.py
tests/test_review_7919708033_diagnostic.py
41 passed, 8 skipped in 2.44s
Locked suite via pytest -q, with GIT_DIR and GIT_WORK_TREE unset:
798 passed, 57 skipped, 2 warnings in 183.57s
Lock check passed. Live trading, order submission, paper submission, and real market-data persistence remain disabled.
```

A later genuine restart still requires independent acceptance of the corrected SHA and a fresh owner grant, and only if enough regular-session time remains before 20:50Z for authentication, 32 actual minutes, five preflight batches, and shutdown.

## December 28, 2026 — Integration corrections for HOLD 8164622963

Independent review HOLD 8164622963 on SHA `9fa858bc2c01e7d56550b83573d70c7657dcbcd9` accepted the core monitoring-retention design and then held paper-activation engineering on the genuine submission boundary, retention-policy details, and the missing production-path evidence. This correction stays on `phase-08-membership-stabilization` against base `fa504021c1a2a015dbfc8fd39b758ce8a3c5ac47`. Accepted fallback `d70b1c91172da25fe26ffff7420b138f0e5dc7d8` is unchanged. Policy remains `monitoring_retention_v1_20261228`. Config digest remains `4f23fd248be754477e30727bb57a3365394ac7150365ea710cd38121eee7aa26`. Search version remains `discovery_search_v1_20261224`. The 32-minute warmup, 5 s compute, 2 s / 1 s / 150 ms freshness, 35% spread, and $100 / 50% caps are unchanged. No authentication, paper order, live order, merge, or market-data persistence was started.

### Genuine submission boundary

Authoritative current entry-screen capture now runs before the final drain, clock sample, tick rebuild, and veto. The prepared capture is bound to the scored frame epoch and the immutable admitted ready set, including coalesced and filtered frames. After drain, a changed quote, IV, or epoch forces another capture/drain/clock/veto cycle or abstain. The final tick is then checked for paired clock, 5 s aggregate compute, 2 s quote freshness, decision validity, risk, epoch, exact current quote/IV/terms, and the complete current ready set. Genuine `_auto_submit` does not recapture and does not submit against a stale tick. An empty admitted ready set fails closed. Held exits remain independent of the entry screen.

Direct owner admission still binds the capture epoch of the view present at admission. A pump sample that could not record a frame epoch stays missing and fails closed.

### Retention policy details

Valid-pair evidence is bound to the causal observation minute, not the capture clock. Recapturing a still-fresh prior-minute quote does not invent a new pair minute. Replacement and new-challenger admission require 32 minutes of warmup plus exit headroom before the earliest of contract `decision_end`, session close, and the authorized session deadline, and they still pass hard-invalid checks including identity. Spread persistence is bound to one challenger identity. Retained healthy members are preferred, and a late session does not force replacement. Monitoring counters are computed on a copy and commit only when membership apply succeeds; an in-flight poll defers both membership and monitoring state. Genuine source connect binds `authorized_deadline_ns` from the session authorization expiry.

### Evidence

Controlled fixtures and local forecast weights only. These results are not genuine Webull observations and are not paper GO. The previous accelerated warmup test is renamed to state that it does not execute production preflight. New focused tests cover the production `sample_cycle` path through intermittent screen failures, five complete `run_full_load_preflight` batches with matching instrument identity, and the actual owner submission path without a stubbed parent.

```text
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q -p no:cacheprovider --tb=short \
  tests/test_review_8164622963_integration.py \
  tests/test_review_8162370313_membership_stabilization.py \
  tests/test_review_8045626433_epoch_diagnostics.py \
  tests/test_phase8_real_runtime.py \
  tests/test_review_8041164522_discovery_correction.py
81 passed, 8 skipped
```

```text
OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q -p no:cacheprovider --tb=short \
  tests/test_review_8164622963_integration.py
15 passed
```

```text
OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q -p no:cacheprovider --tb=short \
  tests/test_review_8164622963_integration.py \
  tests/test_review_7930682552_submission_boundary.py \
  tests/test_review_7926666770_compute_budget.py
32 passed
```

```text
uv lock --check --python 3.12.13
Resolved 107 packages

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q -p no:cacheprovider --tb=line
790 passed, 57 skipped, 2 warnings in 182.29s
```

```text
cd dashboard && npm ci && npm test && npm run build
3 dashboard tests passed; production build succeeded
```

### Tuesday 2026-12-29 operational prerequisites

Monday session `monday-readonly-20261228-8159425917` remains stopped and grant 8159425917 remains consumed. No leftover operator process or port 8787 listener was observed during this correction. Tuesday 2026-12-29 is a regular 2026 session. This SHA is not paper GO. After independent acceptance of the exact corrected SHA, a fresh explicit date- and SHA-bound owner grant is required before any genuine discovery, authentication, warmup, preflight, paper activation, or session start. Calendar support remains 2026-only.

## December 28, 2026 — Membership stabilization for comment 8162370313

Owner-approved corrective action after the Monday routing-disabled session: separate monitoring eligibility from trading eligibility so temporary market-data fluctuations do not reset contract warmup. This work is on `phase-08-membership-stabilization` from accepted `fa504021c1a2a015dbfc8fd39b758ce8a3c5ac47`. Accepted fallback `d70b1c91172da25fe26ffff7420b138f0e5dc7d8` is unchanged. Search ranking, screening gates, risk limits, 5 s compute, 2 s freshness, and the 2026 calendar limitation are unchanged. No authentication, paper order, live order, merge, or market-data persistence was started.

### Monday session closeout

Session `monday-readonly-20261228-8159425917` ran at `fa504021c1a2a015dbfc8fd39b758ce8a3c5ac47` under consumed grant 8159425917. Optimized discovery passed: 16 affordable eligible contracts, 5 selected, 36 unique queried, 0.51 s search. The continuous routing-disabled session authenticated, warmed models, and kept `live_routing` false. Warmup never reached 32 contiguous option minutes because `_screened_or_nearest` replaced membership from the instantaneous screen; zero admits dropped to pinned-only and IV/mid series were popped on leave. Last observed aggregates before stop showed contiguous option points well below 32, with membership size changing and empty monitored sets.

Dashboard graceful stop was unavailable because `OPTIONSBETA_DASHBOARD_TOKEN` was absent. SIGINT was sent instead. The process exited, port 8787 closed, and no leftover operator process remained. Stderr recorded `KeyboardInterrupt` during `sample()`. Paper never activated, so there was no exposure or order. No market-data retention artifacts were kept. The prior grant is consumed; this closeout does not authorize restart or authentication.

### Stable monitoring versus entry eligibility

The initial screened shortlist becomes retained monitored membership, max 5 including held/pending. During the first 32 elapsed minutes, valid in-scope members stay monitored across a single stale, wide, missing-IV, size, affordability, or absent-refresh observation. Hard removal is limited to conclusively invalid, expired, nonstandard, identity-conflicting, or insufficient remaining session/contract exit headroom. Held and pending instruments stay pinned. Early replacement requires five consecutive completed RTH minutes without a genuine usable IV/mid pair, a currently fully screened challenger, and remaining warmup plus exit headroom; otherwise the recoverable member stays monitored. After the initial retention window, persistent entry-screen failure of at least 5 minutes, or sustained 5 percentage-point spread improvement for 5 minutes, may replace at most one member per cycle when a verified challenger exists. Probe rotation still does not reset retained warmup. Genuine leave/re-admit still resets.

Entry still requires the current full screen: 35% relative spread, positive uncrossed BBO and sizes, positive IV, paired 2 s / 1 s / 150 ms observational checks, standard terms, expiry/headroom, settled cash, risk budget, and fees. Owner-loop capture recomputes per-member verdicts from current books. `membership_health` READY intersects that current screen. Preflight, coalesced frames, postcompute refresh, handoff, and final genuine submit regrade the current ready set and abstain if it changed after scoring. Held exits remain independent of entry eligibility.

Warmup continues to collect causal fresh IV and mid for retained members when the quote is observationally fresh, uncrossed, positive, and has positive IV, even if spread or affordability currently fail. Missing minutes are not invented. Reconnect, clock, and admission breaks still clear genuine histories. Public diagnostics expose sanitized monitoring counts only.

Policy version `monitoring_retention_v1_20261228`. Config digest `4f23fd248be754477e30727bb57a3365394ac7150365ea710cd38121eee7aa26`. Search version remains `discovery_search_v1_20261224`.

### Evidence

Synthetic fixtures only. No genuine Webull warmup or preflight was rerun under the consumed grant.

```text
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q -p no:cacheprovider --tb=short \
  tests/test_review_8162370313_membership_stabilization.py \
  tests/test_m1_option_series.py
31 passed
```

```text
uv lock --check --python 3.12.13
Resolved 107 packages

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q -p no:cacheprovider --tb=line
782 passed, 50 skipped, 2 warnings in 183.35s
```

```text
cd dashboard && npm ci && npm test && npm run build
3 dashboard tests passed; production build succeeded
```

Weighted model tests were skipped because `OPTIONSBETA_FORECAST_WEIGHTS` was unset. This correction is not paper GO.

The remaining Monday window after 20:14Z cannot fit startup, 32 genuine option minutes, five preflight cycles, and 5 minutes of shutdown before the 20:50Z / 12:50 PM Pacific cutoff. After independent acceptance of the exact SHA, a fresh explicit owner grant is required for one discovery plus continuous read-only session. Paper activation remains a separate explicit decision after genuine preflight GO on that same running revision.

## December 28, 2026 — Capture-epoch and discovery-diagnostics correction for HOLD 8045626433

Independent review HOLD 8045626433 on SHA `6e114bb00b3333c61c1b16d9da28e64d48c72f9d` accepted the integrated discovery coverage evidence and per-member warmup admission design, then held continuous paper readiness for two residual integration defects: a six-field capture epoch that the owner truncated before comparison, and discovery diagnostics that advertised cached screen counts as current while emitting instrument-identity fields. This correction stays on `phase-08-discovery-search` against accepted fallback `d70b1c91172da25fe26ffff7420b138f0e5dc7d8`. Search ranking, screening gates, risk limits, and the 2026 calendar limitation are unchanged. No authentication, paper order, live order, or market-data persistence was started.

### Canonical capture epoch

Capture, current owner view, submitted frame, preflight, and handoff now share `canonical_capture_epoch`: stream generation, stock generation, clock generation, membership tuple, membership generation, and per-contract admission. The owner stores the full recorded frame epoch and compares every field. A genuine real-source entry with a missing epoch fails closed. Probe-only rotation that leaves membership and admission unchanged does not veto. Exit handling remains on the independent fixture-owner path and is not gated by this entry epoch check.

### Discovery diagnostics

Owner-loop `discovery_aggregates` recomputes current screening counts from authoritative time, remaining cash, fees, and fresh underlying/option observations. The last screen payload is retained separately with its original timestamp and labeled historical. If the current snapshot cannot be computed, the status is explicit `empty` or `unknown`. Public diagnostics use an opaque local `chain_epoch_id` and counts only. Genuine runtime capture failure returns unavailable/unknown instead of reading mutable runtime state off-loop. `probe_polls` counts probe snapshot polls rather than probe names.

### Evidence

Synthetic fixtures only. The accepted 484-name integrated benchmark was not repeated.

```text
uv run --locked --extra dev pytest -q -p no:cacheprovider --tb=short \
  tests/test_review_8045626433_epoch_diagnostics.py \
  tests/test_review_8041164522_discovery_correction.py \
  tests/test_review_8040517915_discovery_search.py \
  tests/test_review_7921291692_discovery.py \
  tests/test_polling.py \
  tests/test_runtime.py \
  tests/test_phase8_real_runtime.py \
  tests/test_review_7919708033_diagnostic.py \
  tests/test_review_7891200762_integration.py \
  tests/test_review_7876059189_lifecycle.py \
  tests/test_review_7876059189_evidence.py \
  tests/test_audit_7820974049.py
165 passed, 3 skipped
```

The skipped tests require `OPTIONSBETA_FORECAST_WEIGHTS=1`.

```text
uv lock --check --python 3.12.13
Resolved 107 packages

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q -p no:cacheprovider --tb=line
763 passed, 50 skipped, 2 warnings in 181.85s
```

Weighted model tests were skipped because `OPTIONSBETA_FORECAST_WEIGHTS` was unset. Search version remains `discovery_search_v1_20261224`. Config digest remains `c5e9c81e3f959b311b669d7fdfac36c1778578eb81ed48617489bbad682d6047`. This correction is not paper GO.

Monday 2026-12-28 is a regular 2026 session, 09:30–16:00 ET. Local operational prerequisites were prepared outside git: session window, expired prior artifacts, public fee/rate/dividend recheck notes, and remaining blockers. Those files do not authorize authentication. The next genuine session still needs independent acceptance of the exact SHA, a separate owner grant, and actual preflight.

## December 24, 2026 — Discovery-search integration correction for HOLD 8041164522

Independent review HOLD 8041164522 on SHA `61136af4d81601ca554bfa9b30fc9a40f96511a7` left three integration gaps: membership continuity, discovery diagnostics, and production-path evidence. This correction stays on `phase-08-discovery-search`. The unique-first deterministic search architecture, screening gates, risk limits, and accepted fallback `d70b1c91172da25fe26ffff7420b138f0e5dc7d8` are unchanged. No authentication, paper order, live order, or market-data persistence was started.

### Membership continuity

Probe-only poll rotation still does not bump membership-facing `state.generation` or `poller.revision`. Membership identity now has its own `membership_generation` and per-contract `member_admission`. A monitored contract that leaves and later re-enters receives a new admission even when the poll set is unchanged. `SampleView` carries those fields. IV/mid series are retained only for current members with unchanged admission, plus pinned held/pending exposure. Probe-only names no longer keep warmup. Capture and handoff epochs include membership generation and the admission snapshot, so a leave/re-admit between captures is visible even if the membership tuple returns to the same values. A same-set promotion does not by itself obsolete an in-flight poll.

### Diagnostics

`unique_returned`, `unique_normalized`, and `unique_ever_usable` are monotonic within a chain epoch. Latest-poll usability is separate. Current snapshot counts remain the fresh screening view and now include stale/evicted observations. `Coverage.returned` is labeled as normalized adapter rows, not raw HTTP rows. Rejected batches are counted as locally rejected/suppressed rather than raw provider coverage. Passing candidates outside selected capacity are `eligible_not_selected`, with passed versus selected totals. Progress and final discovery aggregates are captured on the runtime owner loop with capture time and chain epoch. A cached diagnostic payload from another epoch is discarded. Search service-latency history is bounded to the poller history length.

### Evidence

Synthetic fixtures only. The integrated path uses a 484-name AAPL chain, real `MarketRuntime`/`Budgets`/`MarketState`/`_poll_loop`/`_select`, and 20-name broker snapshot calls. Declared simulated option-snapshot service latency is 10 ms. This is not a genuine Webull throughput measurement.

Observed on this machine during the correction run:

- Unique-first coverage reached 484/484 in 6.01 s simulated search time after universe readiness, within the provisional 180 s budget.
- 25 option snapshot polls, maximum batch 20, 24 quota waits.
- Search rank/select CPU for the 484-name chain: 0.873 ms.
- Early stop admitted a 1–5 screened shortlist before full unique coverage when fresh synthetic books passed screening.
- Zero eligible books abstained and did not freeze.
- Held and pending instruments kept poll seats.

```text
uv run --locked --extra dev pytest -q -p no:cacheprovider --tb=short \
  tests/test_review_8041164522_discovery_correction.py \
  tests/test_review_8040517915_discovery_search.py \
  tests/test_review_7921291692_discovery.py \
  tests/test_polling.py \
  tests/test_runtime.py \
  tests/test_phase8_real_runtime.py \
  tests/test_review_7919708033_diagnostic.py \
  tests/test_review_7891200762_integration.py \
  tests/test_review_7876059189_lifecycle.py \
  tests/test_review_7876059189_evidence.py
132 passed, 3 skipped
```

The skipped tests require `OPTIONSBETA_FORECAST_WEIGHTS=1`.

```text
uv lock --check --python 3.12.13
Resolved 107 packages

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q -p no:cacheprovider --tb=line
753 passed, 50 skipped, 2 warnings in 182.23s
```

Weighted model tests were skipped because `OPTIONSBETA_FORECAST_WEIGHTS` was unset. Search version remains `discovery_search_v1_20261224`. Config digest remains `c5e9c81e3f959b311b669d7fdfac36c1778578eb81ed48617489bbad682d6047`. This correction is not paper GO. The next genuine session still needs independent acceptance and a separate owner grant. The 2026 calendar limitation remains.

## December 24, 2026 — Optimized deterministic discovery search for review 8040517915

Owner-approved brief 8040517915 asked for a production-grade discovery search after the December 24 genuine NO-GO at accepted SHA `d70b1c91172da25fe26ffff7420b138f0e5dc7d8`. That run observed a 484-name chain, 228 cumulative returned rows, and 7 current screening quotes, all rejected as unaffordable. The 477 `missing_two_sided_bbo` count was not treated as evidence that those contracts were illiquid. This work is on `phase-08-discovery-search`, based on that accepted SHA. The accepted checkout remains the fallback.

### Why conversion was low

Discovery previously used a 30-second window and an overlapping ~30-second probe hold. Runtime state keeps only the current poll batch. Screening uses `state.latest()` with the unchanged 2 s observational freshness window. Cumulative poll rows therefore overstated the contracts that still had a current screening BBO. Probe rotation also incremented market-state generation and poller revision, which would reset membership health if unique-first coverage advanced every batch.

### Architecture

`activation.search.DiscoverySearch` keeps transient per-chain-epoch search state: queued, attempted, returned, usable, retryable, promising, and terminal. Ranking uses the causal underlying book, strike, direction, expiry, moneyness, and a conservative American intrinsic lower bound. Intrinsic-unaffordable names are deprioritized and never excluded. Likely affordable near-budget OTM names are preferred only as a scheduling hint. Direction and expiry are stratified. After unique coverage, fewer attempts win so lower-ranked names are not starved. Black–Scholes was not added: no invented IV, no European estimate as an American price, and estimates never admit a contract.

The scheduler covers distinct names first, holds the current probe batch until that snapshot completes or is rejected, then rechecks promising and temporarily missing observations. Snapshot batches stay at most 20 names. Membership, held, and pending keep reserved seats. Probes are never treated as tradeable members. Probe-only poll-set changes bump an internal poll epoch so obsolete in-flight batches are discarded, while membership generation and poller revision stay unchanged. Continuity still resets on an actual membership or epoch break.

Discovery now starts a versioned 180-second search budget after universe readiness. Chain/connect time and search time are reported separately. The loop stops early when 1–5 current screened contracts are available. Session, early-close, authorization, 32-minute warmup, and shutdown headroom bounds are unchanged. Zero screened membership remains NO-GO. Unscreened nearest-strike membership is still not frozen. `screen_membership` ranking, hysteresis, spread, IV, freshness, skew, fees, and the $50 all-in cap are unchanged.

Diagnostics are sanitized aggregates only: unique attempted/returned/usable, not-yet-queried, exclusive reasons with denominators, independent gate-failure counts, current snapshot counts, poll rows versus unique instruments, quota waits, retries, latency, CPU/RAM, and time-to-first-eligible. Raw quotes and per-contract search metadata stay in RAM.

### Alternatives considered

Keeping the 30-second overlapping rotation would continue to starve unique coverage. Treating historical probe quotes as current screening BBOs would violate freshness and causality. Bumping membership generation on every probe rotation would invalidate warmup during a continuous session. Adding a pricing model for ranking would create an inference dependency and an eligibility shortcut. None of those were implemented.

### Validation

Synthetic fixtures only. No authentication, paper order, live order, or market-data persistence was started under this brief.

```text
uv run --locked --extra dev pytest -q -p no:cacheprovider --tb=short \
  tests/test_review_8040517915_discovery_search.py \
  tests/test_review_7921291692_discovery.py \
  tests/test_polling.py \
  tests/test_runtime.py \
  tests/test_phase8_real_runtime.py \
  tests/test_review_7919708033_diagnostic.py \
  tests/test_review_7891200762_integration.py
98 passed, 1 skipped
```

The skipped real-runtime test requires `OPTIONSBETA_FORECAST_WEIGHTS=1`.

```text
uv lock --check --python 3.12.13
Resolved 107 packages

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q -p no:cacheprovider --tb=line
740 passed, 50 skipped, 2 warnings in 182.55s
```

The first full-suite run recorded one timing failure in `tests/test_forecast_worker.py::test_timeout_latches_until_blocked_engine_finishes_then_recovers` (`completed=0` after a blocked engine). That test passed in isolation, and the later full suite passed. The overlap with host load is a possible explanation and is not established as the cause. Weighted model tests were skipped because `OPTIONSBETA_FORECAST_WEIGHTS` was unset.

```text
dashboard: npm ci && npm test && npm run build
3 dashboard tests passed; production build succeeded
```

Search version: `discovery_search_v1_20261224`. Config digest remains `c5e9c81e3f959b311b669d7fdfac36c1778578eb81ed48617489bbad682d6047`. Hardware observed on this machine: Apple M5, 24 GB RAM, arm64.

Genuine validation remains a later independently accepted SHA plus a separate owner authorization on an approved session. This change is not paper GO.

## December 23, 2026 — Optional last-trade zero timestamp correction for review 7998458554

Independent review 7998458554 accepted the genuine diagnostic finding that option snapshot batches failed in optional `last_trade_time` normalization. The exact invalid integer was not retained. This correction is on `phase-08-optional-last-trade-zero`, based on accepted trading SHA `01a983435a7b28d260bdb3e7550dad839c914b29`. The diagnostic branch is not merged.

In `_timestamp_ms_to_ns`, bool and float values are still rejected before any zero handling. Only optional `last_trade_time` exact zero maps to absent, including integer `0` and exact numeric strings `"0"` and `"0.0"` already accepted by the Decimal parser. Required `quote_time` zero, missing, or invalid still rejects. Optional negative, fractional, nonfinite, bool, float, and above-bound last-trade timestamps still reject. Valid positive timestamps are unchanged. No timestamp is invented. BBO/IV freshness, identity, poller, forecasting, pricing, risk, and execution behavior are unchanged.

`OptionQuote.last_trade_timestamp_ns` already admits `None`. Market-state future checks treat a missing last-trade timestamp as absent.

Targeted offline tests, labeled synthetic fixtures only:

```text
uv run --locked --extra dev pytest -q -p no:cacheprovider --tb=short tests/test_broker.py tests/test_sdk.py tests/test_polling.py
36 passed, 1 warning in 0.79s
```

This correction is not paper GO. No authentication was started.

## December 22, 2026 — Paper-submission boundary correction for review 7930682552

Independent scoped review 7930682552 accepted `09bc04e8b9be35d056d37d4e81b4ed7b29fb9a78` for routing-disabled diagnostic and continuous read-only preflight engineering, and identified one paper-only boundary issue. This correction is on the isolated branch `phase-08-paper-submission-boundary`, based on that SHA. The accepted amendment checkout and the fallback checkout are unchanged.

The 5000 ms end-to-end computation budget, the 2000 ms observation and execution freshness limits, the 1000 ms skew limit, the 150 ms clock-uncertainty bound, and the existing risk limits are unchanged.

### Final submission clock

- Queued book updates are drained before the submission clock is sampled.
- The submission tick is built from the clock sampled after that drain, together with the current option and underlying books.
- The presubmission check validates that tick and no longer drains book updates against an earlier tick clock.
- If book updates arrive while the tick is checked, the owner drains them and rebuilds the tick from a clock sampled after that later drain. After three attempts, updates that remain queued veto submission.
- Decision timing is recorded after simulated submission, so that recording does not sit between the final check and submission.
- The presubmission check still covers quote and implied-volatility identity, decision expiry, entry risk state, and the aggregate computation budget against the submission tick clock.

### Post-submit reporting

- The computation-budget check after durable admission, before submission, can still change a decision to ABSTAIN and prevent submission.
- A computation-budget overrun observed after effect persistence and snapshot publication is recorded as `phase8_publication_budget` with classification `post_submit_reporting_latency`.
- That late reporting event records the decision kind, submission result, order id, and approval result already produced. It does not replace the returned decision or the recorded candidate, intent, or order outcome with ABSTAIN.
- The same preservation applies to a late no-trade publication.

### Validation

Observations in these tests are labeled gated test doubles. This is synthetic engineering evidence.

```text
Targeted boundary and lifecycle tests, OPTIONSBETA_FORECAST_WEIGHTS=1:
tests/test_review_7930682552_submission_boundary.py
tests/test_review_7926666770_entrypoint_lifecycle.py::test_production_entrypoint_reserve_fill_exit_restart_and_settlement
4 passed in 19.03s

Full locked suite, without OPTIONSBETA_FORECAST_WEIGHTS:
uv run --locked --extra dev --extra storage --extra forecast --extra pricing --extra dashboard pytest -q -p no:cacheprovider --tb=short
714 passed, 50 skipped, 2 warnings in 219.79s

Full suite with OPTIONSBETA_FORECAST_WEIGHTS=1:
762 passed, 2 skipped, 2 warnings in 287.21s
```

The three new boundary tests require local model weights, so the suite without that setting skipped them. The weighted suite ran them.

Earlier full-suite runs on this uncommitted correction recorded failures in the lifecycle test and in the drain-clock boundary test. Those runs overlapped another pytest process. The lifecycle test also failed on unchanged `09bc04e8b9be35d056d37d4e81b4ed7b29fb9a78` during that overlap, with `executable quote changed after post-compute validation`. The later isolated targeted run and both later full suites passed. The overlap is a possible explanation and is not established as the cause.

The new tests cover:

- Clock advancement of 2.5 s and a changed quote during the final queue drain. Submission is rejected and no simulated order is created.
- Clock advancement of 100 ms during the final drain. The submitted tick clock is at least the clock after that drain and equals the clock observed at `submit_candidate`.
- A 5.1 s delay during effect persistence after simulated submission. The returned decision, last pipeline decision, admission record, effect record, and order remain the submitted candidate, and the late publication is classified as post-submit reporting latency.

### Tuesday read-only session

Owner authorization 7957567813 permitted one genuine discovery and, after a successful fresh screened freeze, one continuous read-only session at `09bc04e8b9be35d056d37d4e81b4ed7b29fb9a78`.

Discovery for session `tuesday-readonly-20261222-7957567813` started at 09:57 CT and ended at 10:03 CT:

```text
status: NO-GO
connected: false
shortlist_frozen: false
reason: source, authentication, or transport fault during discovery connection: authentication_failed
```

No shortlist was frozen. The continuous session, live option warmup, computational measurements, and five preflight cycles did not run. Discovery was not retried. The authorization does not allow automatic retries.

Paper activation still requires acceptance of the final revision, genuine preflight on that same running revision, separate explicit owner authorization, and explicit `trading_start`. A replacement revision for a running session would require restart, re-authentication, and the 32-minute warmup, under new bounded owner authorization. No paper authorization file was created. No live order or merge was performed.

## December 21, 2026 — Corrections for independent review comment 7928858279

Independent review of amendment `eba83ec01a8f2dc915dc129c01c7c50725c839c0` accepted the scoped version 3 timing design and held preflight and paper readiness on three defects. This correction addresses those defects on `phase-08-compute-budget-amendment`.

The 5000 ms end-to-end computation budget, the 2000 ms observation and execution freshness limits, the 1000 ms skew limit, the 150 ms clock-uncertainty bound, and the existing risk limits are unchanged.

### Per-contract preflight evidence

- Post-compute scoring records one validation result for every admitted contract: whether a refreshed observation was captured, whether the contract was valid, whether a valid input-change veto occurred, the policy decision kind, and the reasons.
- Preflight requires a captured post-compute observation for each admitted contract. It counts a contract complete only when its original computation and its refreshed validation are both valid.
- A material input-change veto with otherwise usable fresh evidence is a valid evaluated outcome and can be a legitimate no-trade. Missing, stale, or unusable refreshed evidence, including unavailable implied volatility, remains missing evidence.
- The refreshed capture must contain exactly the admitted contract membership, without duplicates or omissions.
- The continuous session and the routing-disabled diagnostic compare the full source capture epoch, including membership outside the ready subset and continuity generations, between the admitted capture and the post-compute capture. A change makes the refresh unavailable and the batch fails.

### Submission-time implied volatility

- The implied volatility used by post-compute validation is bound to the chosen decision result.
- Immediately before simulated submission, the owner requires that validation implied volatility and the current observed implied volatility to be available. The current implied volatility must be tied to the latest quote observation, must be within the 2000 ms freshness limit, and must equal the validated implied volatility. Any change after validation vetoes submission, including when the bid and ask are unchanged.
- A later observation without implied volatility clears the previously known value under version 3.
- The submission tick is rebuilt from the current clock, current option book, and current underlying book after durable admission. The presubmission check validates that tick, including option and underlying identity.

### Paired clocks and publication budget

- Version 3 preflight and the owner use the actual UTC clock readings. They no longer replace a backward UTC reading with the cutoff or an earlier UTC reading.
- Version 3 forecast publication keeps the actual post-compute clock readings.
- An immutable cutoff more than 150 ms after actual admission is rejected.
- The 5000 ms budget is checked through publication for every decision, including no-trade. Preflight checks it when the result is published. The owner checks it after durable admission and again after effect persistence and snapshot publication, and records a publication-budget event when that final check fails.
- Preflight records final UTC and monotonic clocks, publication clocks, per-contract validation results, and post-compute quote age at the final clock.

### Validation

Observations in these tests are labeled gated test doubles. This is synthetic engineering evidence.

```text
Targeted correction tests:
tests/test_review_7928858279_corrections.py
10 passed

Full locked suite:
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
759 passed, 2 skipped, 2 warnings in 246.92s

Full suite with OPTIONSBETA_FORECAST_WEIGHTS=1:
759 passed, 2 skipped, 2 warnings in 246.21s

uv lock --check --python 3.12.13: passed
Offline mock defaults and risk limits: safe
Dashboard: 3 tests passed; build succeeded; npm audit 0 vulnerabilities
```

The new targeted tests cover:

- Two admitted contracts where the first has valid fresh evidence and the second has missing refreshed implied volatility, a stale refreshed quote, or is omitted from the refresh. Each batch is missing evidence and is not certified.
- Two admitted contracts with complete fresh validation, which remains a healthy batch.
- Preflight UTC rollback.
- Late preflight publication beyond 5000 ms without a candidate.
- Unchanged bid and ask with an implied-volatility change after scoring, and with missing implied volatility after scoring. Both veto simulated submission.
- Owner UTC rollback during computation.
- Late owner publication of a no-trade decision beyond 5000 ms.

### Fallback and authorization

- Fallback checkout `/Users/ronny/Desktop/Fun Projects/optionsbeta` remains at `62151ff6b5b2cbf3dc17a7db1748775569508973`, and branch `phase-08-compute-budget-fallback` remains at that SHA.
- PR #25 remains open with head `62151ff6b5b2cbf3dc17a7db1748775569508973`.
- Tuesday authorization remains bound to the fallback SHA.
- No Webull authentication, paper activation, live order, or merge was performed.
- Genuine candidate capacity evidence, five genuine healthy distinct complete preflight cycles, and explicit paper authorization remain outstanding.

## December 21, 2026 — Compute budget separated from freshness, review comment 7926666770

**Owner-approved amendment:** Separate the provisional 5000 ms end-to-end decision compute budget from the 2000 ms market-data and execution freshness requirements. Complete integrated paper-execution lifecycle validation with accelerated controlled fixtures. Preserve accepted SHA `62151ff6b5b2cbf3dc17a7db1748775569508973` as the Tuesday read-only fallback.

### Fallback preservation

- Branch `phase-08-compute-budget-fallback` points to `62151ff6b5b2cbf3dc17a7db1748775569508973`.
- Checkout `/Users/ronny/Desktop/Fun Projects/optionsbeta` remains on `phase-08-four-contract-warmup` at `62151ff6b5b2cbf3dc17a7db1748775569508973`. Its configuration remains version 2, and `config/system.yaml` SHA-256 remains `199ea3d61394eb95f9ad64dce77c1432e201d276718dc29027c2de40abd3c9dc`.
- PR #25 head remains `phase-08-four-contract-warmup` at that SHA.
- Tuesday authorization and review files under `.local/` remain bound to `62151ff6b5b2cbf3dc17a7db1748775569508973`. They were not rebound to the amendment.
- The amendment is on branch `phase-08-compute-budget-amendment`, in the separate worktree `/Users/ronny/Desktop/Fun Projects/optionsbeta-compute-budget`.

### Implementation

- Configuration version 3 adds `decision_compute_budget_ms: 5000` to the session, forecasting, and pricing sections. Forecasting, pricing, and strategy `request_max_age_ms` remain 2000. The configuration rejects any other request age and any compute budget other than unset or 5000. Version 2 keeps the previous computation behavior.
- The 5000 ms budget is one end-to-end limit from immutable decision admission through forecast, pricing, scoring, queue, publication, and post-compute revalidation. Paired monotonic and UTC elapsed times reject negative elapsed time and elapsed time above 5000 ms.
- Internal computation checks that measure age from the request timestamp include observation age at admission of at most 2000 ms. Under version 3 those intermediate checks use 7000 ms. The decision path separately enforces 5000 ms from admission. Observation timestamps are not restamped.
- Input observations must be within 2000 ms at admission. Future timestamps beyond the 150 ms clock-uncertainty bound are rejected. Cross-instrument skew remains 1000 ms.
- After computation, the owner revalidates the original model output against current owner-loop books. The original forecast cutoff, horizon, and target are unchanged. Both original model mark hurdles are evaluated again against the fresh ask plus verified round-trip costs, disagreement against the current spread, and current eligibility and size.
- Decision validity is bound to the fresh quote's 2000 ms freshness, the original forecast expiry, and the contract and session deadlines.
- Immediately before simulated submission, the owner checks the compute budget, configuration, admitted generation, decision validity, executable quote freshness and skew, quote changes after validation, underlying changes, contract terms, open positions, working orders, and entry halts.
- Exit, risk, and emergency handling continue on the owner loop while inference runs off that loop.
- Preflight and the routing-disabled diagnostic take a post-compute source capture and report input age at admission, compute and queue time, post-compute refresh and revalidation latency, post-compute quote age, submission-time quote age, and total decision age. Preflight submission-time age is null because preflight is routing-disabled.
- Held-position forecast evaluation builds stored quotes from the latest books. A post-compute book can be available after the original forecast cutoff, which previously failed stored-quote causality and halted the entry path with `admission or execution mutation is unproven`. The stored quote cutoff now covers the availability of those later books. The forecast request cutoff is unchanged.

### Post-compute invalidation rule

Pricing uses the underlying bid as its spot. The fresh underlying bid is compared with that input:

```text
impact = abs(delta) * abs(fresh_underlying_bid - pricing_spot)
       + abs(vega_per_unit_vol) * abs(fresh_iv - pricing_iv)
```

The decision abstains when delta or vega is unavailable and the corresponding input changed, when fresh implied volatility is unavailable, when the estimated impact is greater than the fresh option bid-ask spread, when contract identity or terms differ, or when continuity, membership, or configuration changed. No weights are fitted.

### Configuration identity

- Configuration version: 3.
- `config/system.yaml` SHA-256: `8d5ec47957312a25f0f056a4cfac000aeffbd0715ff9fdcf08ea3ff6dbbbe322`.
- Loaded configuration digest: `c5e9c81e3f959b311b669d7fdfac36c1778578eb81ed48617489bbad682d6047`.

### Validation

All observations in these tests are labeled gated test doubles or synthetic fixtures. This is synthetic engineering evidence. No Webull authentication was performed for the amendment, and no genuine market-data capacity result is claimed. The 5000 ms limit is an owner-approved provisional limit, not evidence of capacity or market edge.

```text
Targeted amendment tests with local model weights:
tests/test_review_7926666770_compute_budget.py
tests/test_review_7926666770_lifecycle.py
tests/test_review_7926666770_entrypoint_lifecycle.py
tests/test_review_7876059189_evidence.py

Full locked suite, pytest -q:
749 passed, 2 skipped, 2 warnings in 242.91s

Full suite with OPTIONSBETA_FORECAST_WEIGHTS=1:
749 passed, 2 skipped, 2 warnings in 242.70s

uv lock --check --python 3.12.13: passed
Offline mock defaults and risk limits: safe
Dashboard: 3 tests passed; build succeeded; npm audit 0 vulnerabilities
```

The two skips are the optional live R2 tests.

Targeted coverage includes:

- Valid 2.27 s computation with fresh post-compute revalidation and simulated submission.
- Stale input at admission, stale quote at submission, and computation longer than 5 s.
- Missing fresh post-compute quote after long computation, changed fresh quote, and material underlying change.
- Quote change between validation and submission.
- Risk configuration change during computation.
- Newer admitted generation discarding a late result, with no buy order.
- Expired decision validity before submission.
- Independent emergency exit while computation is in flight.
- Five distinct sustained preflight batches with post-compute refresh captures.

Production entrypoint lifecycle, `python -m optionsbeta.operator paper --gated`, with a controlled gated source:

- Durable reserve, intent, submission, and simulated fill.
- Partial fill and cancellation of the remaining quantity.
- Emergency exit.
- Restart with the open simulated position retained and no additional buy order.
- T+1 settlement of simulated sale proceeds.
- Source disconnection halts the source and produces no simulated submission.

The child process clock is placed on the gated fixture session date, 2026-12-14. The synthetic gated contract expires on 2026-12-18. On the current date, the unmodified gated entrypoint rejects that expired contract and records `source pump fault`. The controlled lifecycle test aligns the synthetic candle ends to the latest closed minute.

Monday authorization fixtures expire at 2026-12-21T20:50:00Z. Test-only clock pinning keeps those fixture modules on Monday 15:00 UTC. Production deadline checks are unchanged.

### Tuesday same-process handoff plan

Use `python -m optionsbeta.operator session --authorize-read-only` only after the amended SHA has independent review and explicit owner authorization bound to that exact SHA and configuration digest. Until then, the previously authorized Tuesday read-only run remains on fallback SHA `62151ff6b5b2cbf3dc17a7db1748775569508973`.

The session command keeps one process and one source connection from startup through model loading, warmup, five distinct full preflight batches, and the wait for a distinct paper authorization. While waiting, it continues sampling so the series remain contiguous. Membership change during that wait requires preflight revalidation. Paper handoff rebinds the same source to the paper authorization and starts the paper owner on that source, with the already loaded models. It does not restart the process to reuse earlier observations. Entries still require an explicit dashboard `trading_start`.

A separate diagnostic command is not the continuous session path, and its result is not a GO decision. Paper trading requires separate explicit owner approval after genuine evidence and engineering acceptance.

Schedule remains 08:00 CT preparation, 08:30 CT discovery, and 14:50 CT hard cutoff. If the amendment is not accepted before the session, use the accepted fallback so the genuine market-data session is not delayed. Do not run parallel sessions or an additional authenticated attempt.

### Limitations

- Genuine counts for one through five contracts, latency tails, and failures are not available from this offline validation.
- This machine is an Apple M5. Its timings do not establish M4 capacity.
- Live order submission and live trading remain disabled. No merge was performed.

## December 21, 2026 — Discovery polling and initialization, review comment 7921291692

**Review finding:** The genuine read-only discovery at accepted `626e89a63c5aad30161c06b310c16e38ef271ef5` ended `NO-GO`. The first command reported `denied` because the Webull credentials were absent from the process environment. The rerun with credentials loaded stopped after its first unscreened `discover_shortlist` result and refused to freeze nearest-strike membership. `cmd_discover` constructed the source without `screening_fees` and `screening_cash`, then assigned runtime screening attributes outside the runtime loop. The owner-loop `discover_shortlist` call passed fees and omitted cash, so cash defaulted to $100 instead of the $50 remaining risk budget.

### Correction

- Discovery checks disabled submission, live trading, and market-data persistence, then checks credential presence before constructing the source. Credentials already in the process environment are used. Otherwise the ignored private `.env` is read through `local_values`, and the two credential values are placed in the process environment without being printed. Missing or unreadable credentials refuse as `credential failure`.
- Verified inputs and the ledger screening budget are loaded before connection. Missing inputs or an unknown budget refuse before source construction.
- `WebullReadOnlySource` is constructed with the authorization path, the verified fees, and `screening_cash` from `_screening_cash_from_ledger()`. The owner-loop `discover_shortlist` call passes the same fees and cash and the runtime monotonic clock for the paired observation cutoff.
- The discovery loop continues after an unscreened result, a missing underlying observation, or screening that admits zero contracts. It freezes only when membership is screened and contains at least one contract. It stops at the 30-second discovery window, the effective session deadline, insufficient remaining warmup time, a runtime source fault, an authorization fault, an unavailable runtime loop, or a screening timeout on the runtime loop.
- Before connection, discovery rejects a Monday authorization expiry later than `2026-12-21T20:50:00Z`, an expired deadline, a day without a regular session, and remaining regular-session time shorter than 32 contiguous option minutes plus 5 minutes of shutdown headroom. The remaining warmup time is checked again on each discovery iteration.
- Connection failures are reported as `source, authentication, or transport fault during discovery connection`. The source is disconnected in `finally`.
- Discovery output includes aggregate attempts, elapsed time, chain contract count, probe coverage, current probe count, option poll count, probe polls matching the current probe set, option rows received, option quote count, rejection categories, last outcome, universe failure, and screening abstention. Rejection categories use the screening fault names, including missing IV, spread, size, terms, stale or skewed observations, and affordability. Output does not include raw quotes.
- With dynamic membership, `_apply_membership` defers replacing the poll set while an option snapshot request is in flight, and marks selection for a later pass. Replacing the poll set during that request changes the poller revision, and the poller discards the response as obsolete.
- The bounded probe window stays selected until every held probe has a stored option quote, or until 30 seconds have elapsed. After that interval the window can rotate.
- The approved Monday input file `.local/verified_inputs_20261221.txt` is unchanged. Its SHA-256 remains `db2a9d9ff6a4d59b63b5e6a0f864203573b2d0732eed75cdf41dae4fb9f7f99d`.

### Validation

Controlled offline fixtures only. No Webull authentication was performed.

```text
Targeted discovery, production entrypoint, and diagnostic tests:
tests/test_review_7921291692_discovery.py
tests/test_review_7891200762_entrypoint.py
tests/test_review_7919708033_diagnostic.py
tests/test_review_7919176660_diagnostic.py
tests/test_review_7891200762_integration.py
36 passed in 131.91s

Full locked suite via pytest -q, with GIT_DIR and GIT_WORK_TREE removed:
714 passed, 16 skipped, 2 warnings in 188.42s

Dependency lock check passed.
Offline mock defaults and risk limits are safe.
Dashboard: 3 tests passed; build succeeded; npm audit 0 vulnerabilities
```

The targeted discovery tests cover continuation from a first unscreened result to a valid screened quote, a bounded `NO-GO` when quotes remain ineligible, missing option observations through the deadline, source construction with the $50 budget and the Monday fee version, refusal before source construction when credentials, verified inputs, the budget, or remaining session time are unavailable, loading credentials from the local `.env` without printing them, source-fault shutdown, and holding the probe window until option quotes are stored.

No lengthy synthetic benchmark was run. No Monday shortlist or screened marker exists. Genuine warmup and capacity measurements for one through five contracts remain unavailable. Another authenticated run requires fresh owner authorization after review. Paper trading remains disabled.

Hardware: MacBook Air, model Mac17,4, Apple M5, 24 GB. M5 results do not establish M4 capacity.

## December 21, 2026 — Diagnostic screening-budget wiring, review comment 7919708033

**Review finding:** `cmd_diagnose` constructed `WebullReadOnlySource` with `screening_fees=inputs.fees` and omitted `screening_cash`. The source default is `None`. With dynamic membership enabled, `MarketRuntime._screened_or_nearest` returns empty membership when fees or cash are `None`, even when valid BBOs exist. That can leave warmup unable to reach readiness.

### Correction

- `cmd_diagnose` passes `screening_cash` from `_screening_cash_from_ledger()`, the same helper used by discovery and the continuous session. The budget is not hardcoded in the diagnostic command, and screening is not bypassed.
- If the ledger budget is unknown or unavailable, the diagnostic refuses before constructing or connecting the source.
- Before connection, the diagnostic requires the screened membership marker beside the configured shortlist. The marker must match the current authorization session id, session date, rule scope, rule revision, and membership digest.
- On the Monday session, an authorization expiry later than `2026-12-21T20:50:00Z` is refused.
- The diagnostic refuses before connection when the remaining regular-session time before the effective deadline is shorter than 32 contiguous option minutes plus the 5-minute shutdown headroom.
- These checks run before model loading and again after model loading, immediately before source construction.
- A connection failure still reaches source disconnection.
- The result records the screening budget and fee version. Diagnostic output remains aggregate counts, identities, ages, latencies, and reasons.

### Input provenance

`.local/verified_inputs_20261221.txt` and `.local/verified_inputs.txt` have the same SHA-256, `ea4f3482cc051f035c62fce887d5f45e5287194a71635d325a8a281f6c8a4000`. The Monday copy's header refers to dated AAPL monthly 2026-12-18. Values were left unchanged.

- Fee: local `webull-paper-fee-v1` is 0.55 per contract on open and 0.55 on close. The public Webull US pricing page, checked December 21, 2026, states no commission for U.S.-listed options. It lists an Options Regulatory Fee of $0.02 per contract, OCC clearing fee of $0, CAT fee of $0.0003 per contract, FINRA Trading Activity Fee of $0.00279 per contract on sales, and SEC fee of $0.0000206 of notional value on sales. The local 0.55 does not match that schedule and has no cited source. **Not established.**
- Rate: local `verified-rate-v1` is 0.05. The U.S. Treasury daily par yield curve lists the 1-month rate as 4.31% on December 18, 2026. The local version identifies no source or observation date. **Not established.**
- Dividend: local `verified-dividend-v1` uses continuous yield 0. Apple's dividend history lists the latest dividend with record date November 12, 2026, payable November 16, 2026, at $0.27, and no later declared dividend. Contracts expiring within 14 calendar days of December 21, 2026 expire by January 4, 2027. That history is consistent with no dividend during their remaining life. The continuous-yield form remains an assumption.

Fee and rate provenance blocks authentication for the genuine read-only session.

### Validation

```text
Targeted diagnostic tests, including review 7919708033 wiring and pre-connection checks: 16 passed in 6.02s
Full locked suite via python -m pytest: 705 passed, 16 skipped, 2 warnings in 198.86s
```

CI run 50853656992 at `89ea0d08753b1a09c876daf8b1378286081907fc` failed during collection. `tests/test_review_7919708033_diagnostic.py` imported `tests.test_review_7876059189_evidence`, and the CI command `pytest -q` does not put the repository root on the import path. The import now uses `test_review_7876059189_evidence`, matching the other test modules.

Rerun with the CI invocation `pytest -q`:

```text
Targeted diagnostic tests: 16 passed in 4.33s
Full locked suite: 705 passed, 16 skipped, 2 warnings in 190.66s
Dashboard: 3 tests passed; build succeeded; npm audit 0 vulnerabilities
```

CI run 50854703529 at `e0cae95f9ea35cd8158962f4f6f6f6d2cd4ecf9b` failed: 9 failed, 696 passed, 16 skipped. All nine failures were in `tests/test_review_7919708033_diagnostic.py`, with refusal reason `OPTIONSBETA_ACTIVATION_REVIEW field is empty`. Those tests change into a temporary directory. The local shell had `GIT_DIR` and `GIT_WORK_TREE` set to this repository, so `git rev-parse HEAD` still returned the commit and the review fixture contained that SHA. CI has no such variables, so the SHA was empty. The tests now set `GIT_DIR` and `GIT_WORK_TREE` to this repository themselves.

Rerun with `GIT_DIR` and `GIT_WORK_TREE` removed from the environment, using the CI invocation `pytest -q`:

```text
Targeted diagnostic tests: 16 passed in 3.16s
Full locked suite: 705 passed, 16 skipped, 2 warnings in 178.49s
```

No lengthy synthetic benchmark was run. No Webull authentication, paper activation, merge, or order submission occurred.

Hardware: MacBook Air, model Mac17,4, Apple M5, 24 GB. The intended deployment host has not been separately identified, and M5 results do not establish M4 capacity.

## December 21, 2026 — Amount proxy and read-only diagnostic preparation, review comment 7919176660

**Owner instruction:** Push the approved amount-proxy change, run regression tests, fix diagnostic progress and timeout reporting and candidate identity and clock issues, prepare the genuine Monday read-only session configuration, and submit the exact SHA for scoped read-only session approval. Do not authenticate Webull or activate paper trading. Preserve the 2-second freshness gate and risk safeguards.

### Changes

- `config/system.yaml`: `forecasting.allow_amount_proxy: true`, approved in comment 7915537689 for paper forecasting and routing-disabled preflight of that configuration. `session.config_version: 2`.
- Configuration file SHA-256: `199ea3d61394eb95f9ad64dce77c1432e201d276718dc29027c2de40abd3c9dc`.
- Loaded configuration digest: `11a1ee0c3450a6aadab1ef1ee5484e0ef5bf401061a18aba76940c8ce627b977`.
- The missing-amount rejection test disables the proxy explicitly, so rejection without the proxy remains tested.
- `python -m optionsbeta.operator diagnose --authorize-read-only --rounds 5` is a routing-disabled diagnostic. It uses `WebullReadOnlySource` and `run_full_load_preflight`. It prints warmup progress, including per-contract option-point counts and reasons. It measures deterministic prefixes of the ready eligible set for candidate counts 1–5. It records series identity checks, request age before compute and at the end, book request ages, stage latency, and wall latency. Failed batches are recorded and sampling continues. A warmup that reaches the deadline reports the last warmup state. The diagnostic writes no preflight success report and starts no paper owner.
- Diagnostic gate or model-load refusal reports the reason without writing or deleting preflight report files.
- Diagnostic rows record paired UTC and monotonic sample clocks, request age, book request and receipt ages, and option quote-change age labeled diagnostic only. Timestamps are not restamped.
- The production read-only source does not expose a backlog counter. The diagnostic reports backlog as not exposed.
- The 2-second freshness limits remain 2000 ms for forecasting and pricing.
- Live trading, broker submission, and real market-data persistence remain disabled.

### Observed results

Production operator session with injected synthetic SDK inputs, shifted Monday clock at real-time speed, and local Kronos-mini and Chronos-2 weights, at `fc7dc74eaa5ffa66d54c5753d8eb48d296d8d0b7`:

- Discovery returned `discovered` with five screened contracts.
- Warmup reached `READY`, with 32 option points on all five contracts. The risk diagnostic passed.
- The first five-contract preflight batch was NO-GO: `forecast request exceeded the 2 s freshness gate`, `current books are not observationally fresh`, `forecast batch is stale`, and `completed=0/5`.
- Wall latency was 2272.9 ms. Forecast stage 976.5 ms, pricing stage 1290.8 ms, scoring 0.03 ms.
- The missing-amount rejection did not occur.

A later synthetic candidate-count benchmark ran for about 51 minutes and ended with `warmup_ready: false` and no candidate measurements. It did not record why warmup did not become ready. No further long synthetic warmup benchmark was run.

The earlier gated 1–5 candidate benchmark failed with `forecast batch is stale`; counts 2–5 also reported `series instrument identity mismatch`. That script copied candidate series while changing only `contract_id`, leaving `instrument_id` as the original contract. Its replay clock started monotonic time at 0, while restamped requests used monotonic values of 60 seconds or more, producing a negative age. The diagnostic records identity checks and request ages from production-source frames without restamping them.

### Validation

```text
Diagnostic tests, including the check that a diagnostic gate refusal leaves preflight reports unchanged: 6 passed
Full locked suite after the diagnostic changes: 695 passed, 16 skipped, 2 warnings in 180.10s
Weighted local-model and production-entrypoint selection: 17 passed in 130.85s
Weighted amount-proxy tests together with diagnostic tests: 11 passed in 10.28s
Dashboard: 3 tests passed; build succeeded; npm audit 0 vulnerabilities
Dependency lock: uv lock --check --python 3.12.13 resolved 107 packages
```

Hardware: MacBook Air, Apple M5, 24 GB. This is not an M4 measurement.

### Remaining limitations

- The five-contract controlled batch exceeded the 2-second freshness gate. No safe compute capacity has been established. The monitoring limit remains five contracts, and no compute cap was changed.
- Genuine Webull capacity measurements have not been collected. Authentication has not been authorized.
- `.local/verified_inputs_20261221.txt` is a copy whose header refers to dated AAPL monthly 2026-12-18. Monday applicability of its fee, rate, and dividend inputs is unconfirmed.
- Monday authorization files and the Monday activation review have not been created.
- Integrated paper-execution lifecycle evidence remains incomplete.
- No paper activation, merge, or live order occurred.

## December 20, 2026 — Consolidated operational integration, review comment 7891200762

**Owner instruction:** Complete the eight acceptance areas in PR #25 comment 7891200762 as one production integration cycle, audit the production path, validate the lifecycle through production entrypoints with local model weights and controlled market-data inputs, and submit one consolidated review package. No unauthorized authentication, paper activation, merge, or live trading.

### Changes

| Area | Change |
|---|---|
| Startup and dashboard | Startup ledger values are unknown until the owner attaches. Startup snapshot includes configuration, source and model health, and preflight and authorization status. Heartbeat refreshes every 0.5 s. Startup stop is checked during model load, authentication challenge, bootstrap, warmup, preflight batches, paper wait, and before handoff. |
| Discovery and screening | Screened marker is JSON bound to session id, session date, scope, rule revision, and membership digest. Screening cash comes from the durable ledger when present. Bounded probes spread across expiries and strikes. State capacity includes the bounded probe poll budget. |
| Membership and exposure | Atomic sample view carries membership, probes, pins, and clock generation. Held and pending instruments stay polled, including previously known contracts absent from the chain. Unknown pinned exposure is recorded and blocks entries. Empty dynamic membership does not emit probe entry frames. Clock-generation changes clear option series. |
| Preflight continuity | Sustained batches reset when membership, ready set, or captured continuity epoch changes. Epoch digest includes the captured stream, stock, and clock generations and membership. |
| Paper entries | Production paper owner limits entry frames to contracts that are ready in the membership health for the capture. Book updates remain available for exits. |
| Risk diagnostic | The routing-disabled diagnostic uses a labeled diagnostic contract inside the 0–14 DTE window when the fixed December 18 gated contract has passed its decision end. Admission checks are unchanged. |
| Deadline and shutdown | Effective deadline is the minimum of authorization expiries and, through the 2026-12-21 session, the Monday cap 2026-12-21T20:50:00Z. Deadline stop checks acknowledgement, retries, and escalates. A latched paper stop ends the session once exposure is flat. Unresolved exposure is reported at shutdown. Cleanup errors are emitted. |
| Operations | Monday runbook lists clean checkout, distinct Monday files, discovery and continuous-session commands, dashboard address, deadline headroom, and independent paper approval. |

### Production-entrypoint lifecycle with controlled SDK inputs

Command path: `python -m optionsbeta.operator discover` and `python -m optionsbeta.operator session`, from `/tmp/optionsbeta-lifecycle`, with injected synthetic SDK clients, shifted Monday clock 2026-12-21 16:00Z, and local Kronos-mini and Chronos-2 weights. Functional code at `daff4e44e9b4293e5d56ae7977f4c42a0e4a04ae`.

- Discovery: `status: discovered`, 5 screened contracts, marker bound to session `monday-integrated-7891200762`, date `2026-12-21`, rule revision, and membership digest.
- Dashboard: loopback `127.0.0.1:8787`; unauthenticated `/api/snapshot` returned 403; authenticated snapshot returned phase, current heartbeat, per-contract IV and mid counts, configuration, and source/model health. WebSocket first-message authentication accepted the fixture token and closed an invalid token with 4403.
- Connection and bootstrap: authenticated read-only preflight connection; 256 underlying bars from historical bootstrap.
- Warmup: all five contracts reached 32 IV points and 32 observed-mid points; warmup state `READY`.
- Risk diagnostic: passed, including positive approval and all four negative rejections.
- Preflight batch: **NO-GO**. `missing amount is rejected unless adapter proxy is explicitly enabled`; `complete healthy per-contract forecast/pricing required for all admitted contracts; completed=0/5`.
- Five distinct batches, paper authorization handoff, explicit `trading_start`, simulated orders, fills, cancellation, exit, settlement, and reconciliation were not reached.

### Blocker requiring an owner decision

Production underlying bar parsing in `src/optionsbeta/market_data/candles.py` does not populate candle `amount`. Kronos rejects a missing amount while `config/system.yaml` keeps `forecasting.allow_amount_proxy: false`. Phase 4 policy says missing amount stays missing unless the labeled amount proxy is explicitly enabled. The proxy was not enabled. The production full-load pipeline therefore cannot complete on this path.

Proposed decision for the owner: either authorize the existing labeled amount proxy for the production forecasting configuration, or confirm that Webull stock bars supply a traded-amount field that the parser should preserve. Until that decision, the lifecycle remains NO-GO after READY.

### Validation

```text
uv run --locked --extra dev --extra storage --extra forecast --extra pricing --extra dashboard python -m pytest -q --disable-warnings
# 689 passed, 16 skipped, 2 warnings

Push CI run 50675001317 at `7601fa3f93947a632224022e5e0e8232f781a18b` failed: 1 failed, 687 passed, 17 skipped. `test_production_source_connects_through_injected_sdk_and_screens` depended on the ignored local owner attestation, which is absent in CI. The integration tests now write controlled attestation and verified-input fixtures.

OPTIONSBETA_FORECAST_WEIGHTS=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 \
  uv run --locked --extra dev --extra storage --extra forecast --extra pricing --extra dashboard python -m pytest -q --disable-warnings \
  tests/test_review_7891200762_entrypoint.py tests/test_review_7891200762_integration.py \
  tests/test_review_7876959060_residual.py tests/test_review_7876059189_evidence.py \
  tests/test_review_7876059189_lifecycle.py \
  tests/test_phase8_loop.py::test_weighted_owner_can_auto_enter_exit_and_liquidate \
  tests/test_phase8_loop.py::test_weighted_delayed_worker_safety_exit_without_stale_buy \
  tests/test_phase8_real_runtime.py::test_weighted_positive_paper_roundtrip \
  tests/test_forecast_weights_local.py tests/test_forecast_benchmark_local.py tests/test_pricing_integration.py
# 51 passed

dashboard: npm test, 3 passed; npm run build succeeded; npm audit, 0 vulnerabilities
```

Local operational forecast benchmark, Kronos-mini MPS + Chronos-2 MPS, synthetic inputs, on Apple M5 with 24 GB:

| Context | Load | Publication p50 / p95 / p99 / max (ms) | Freshness age p95 (ms) | Queue wait p95 (ms) | Dropped | Within 2 s |
|---|---|---|---|---|---|---|
| 256 bars, single contract | 8 requests | 227.53 / 240.20 / 240.20 / 240.20 | 240.80 | 0.049 | 0 | yes |
| 256 bars, 8 contracts | 8 requests | 437.23 / 550.16 / 550.16 / 550.16 | 635.85 | 454.65 | 0 | yes |

Peak RSS 1061.0 MB. MPS current allocation 30.8 MB; driver allocation 488.2 MB. Free disk about 81.3 GB. These measurements cover forecast-worker publication. They do not measure a completed production preflight batch, because that batch stopped on missing amount.

A separate attempt to measure full-load preflight for 1–5 gated candidates failed with `forecast batch is stale`, and multi-candidate frames also had series identity mismatches. Those timings are excluded.

### Remaining limitations

- The complete lifecycle through paper execution is blocked by the missing candle amount.
- Authorization files that expire after the Monday cap are bounded by the cap at runtime. They are not rejected as files, because accepted fixtures use expiries in 2099.
- Friday authorization, shortlist, and session-output files remain under ignored `.local/`. The Friday process is not running. The Monday runbook requires distinct Monday filenames.
- Criterion 7 scenario coverage is incomplete because the lifecycle stops at the first preflight batch.
- No genuine Webull session, paper activation, merge, or live order occurred.

## December 20, 2026 — Residual operational findings, review comment 7876959060

**Owner instruction:** Resolve residual operational findings on the production execution path: discovery authentication, dynamic membership, readiness, and session shutdown. Do not revisit accepted components or add features. Demonstrate the integrated lifecycle and submit the exact corrected SHA.

### Corrections

| Residual | Change |
|---|---|
| Discovery authentication | `connect` records the originally validated mode before challenge. Post-challenge recheck uses that mode and rechecks rule scope. Failure disconnects. |
| Dynamic membership | Initial membership can be replaced by owner-loop screening. Bounded chain probes are polled within one snapshot batch. Verified fees and cash are passed into the runtime. Unscreened discovery is not frozen or preserved. Retained warm peers keep IV/mid history across membership replacement; reconnect still clears series. Membership changes reset sustained batches and update the membership file only after successful preflight. |
| Readiness | A contract without a current observation is not READY. A global fault removes ready IDs. Arrival digest uses observation liquidity identity and continuity, so a new capture time of unchanged content is not a distinct arrival. Real owner entry rejects a decision whose source generation or membership changed while it was in flight. |
| Shutdown | Startup graceful/emergency stop requests cancellation. The paper loop stops at the authorization deadline, capped at Monday 2026-12-21 20:50Z, and requests graceful stop during the 5-minute exit headroom. Cleanup stops the dashboard, owner, and source. |

### Author validation (offline; no Webull authentication)

```text
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 678 passed, 16 skipped

OPTIONSBETA_FORECAST_WEIGHTS=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 \
  uv run --locked --extra storage --extra forecast --extra pricing pytest -q \
  tests/test_review_7876959060_residual.py \
  tests/test_review_7876059189_evidence.py \
  tests/test_review_7876059189_lifecycle.py \
  tests/test_phase8_loop.py::test_weighted_owner_can_auto_enter_exit_and_liquidate \
  tests/test_phase8_loop.py::test_weighted_delayed_worker_safety_exit_without_stale_buy \
  tests/test_phase8_real_runtime.py::test_weighted_positive_paper_roundtrip \
  tests/test_forecast_weights_local.py tests/test_forecast_benchmark_local.py \
  tests/test_pricing_integration.py
# 40 passed (actual local M4 weights on controlled gated inputs; engineering evidence)
```

**Exact functional SHA:** `69ab8637c176d1dce643d6782235fd15e080319e`. Branch: `phase-08-four-contract-warmup` / PR #25.

Controlled fixtures are labeled as such. No genuine Monday Webull session was run. Independent review, fresh authorizations, paper activation, and merge remain separate owner decisions.

## December 19, 2026 — Independent review HOLD 7876059189 A–F consolidated correction

**Owner instruction:** Address findings A–F as one cohesive correction. Prioritize end-to-end operational behavior; demonstrate startup→paper lifecycle with actual model weights and controlled market-data inputs before resubmit. No extra features, architectural expansion, unauthorized authentication, or merges.

### Corrections

| Finding | Change |
|---|---|
| A | `StartingOwner` uses `RLock`; `update_phase` releases before `copy_snapshot`; truthful heartbeat; `apply_warmup` + `_warmup_progress(slot=…)`; `sample_clock` returns paired `ClockSample` (STARTING `/api/snapshot` no longer 500); live `OwnerSlot.heartbeat_mono_ns`; latency snapshot copies deque under race |
| B | `filter_frame_to_ready`; membership vs ready/arrival digests; every preflight batch takes its own sample and grades ready from that capture; `SustainedPreflight` requires 5 distinct `arrival_digest`s |
| C | Observational age/skew helper (not quote_time); fees in all-in affordability; `runtime._select` screens AAPL when BBOs exist (no nearest-strike force on zero admits); discover emits `screened` |
| D | Generation/stream/stock change clears IV/mid series; capture failure never claims READY from stale `last_view`; membership_health sets degraded/ineligible/global_fault; `health_epoch` from view generation |
| E | Distinct paper vs RO auth paths required; paper `session_id` must match preflight; post-challenge auth recheck before runtime; RO→paper rebind same session_id + distinct paths; session cleanup disconnects source |
| F | `tests/test_review_7876059189_lifecycle.py` + `tests/test_review_7876059189_evidence.py` (production `_preflight_on_source` 1-ready+4-cold) + weighted gated path with actual local weights |

### Author validation (offline; no Webull authentication this turn)

```text
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 671 passed, 16 skipped

OPTIONSBETA_FORECAST_WEIGHTS=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 \
  uv run --locked --extra storage --extra forecast --extra pricing pytest -q \
  tests/test_review_7876059189_evidence.py \
  tests/test_review_7876059189_lifecycle.py \
  tests/test_phase8_real_runtime.py tests/test_phase8_loop.py
# 106 passed (actual local M4 weights; engineering evidence, not trading evidence)
```

**Exact functional SHA:** `ba1aa662f06488336b796f4ff08004d5274c9ef2`. Branch: `phase-08-four-contract-warmup` / PR #25. Prior tip: `1b6da49` / `bda1e2a`.

**Known limitation (non-frozen discovery path only):** runtime screening can only grade contracts already monitored; zero admits empties membership until refresh re-bootstraps nearest strikes. Frozen preflight/paper path is unaffected.

### Blockers (unchanged intent)

1. Independent ACCEPT of this SHA (author cannot self-ACCEPT).
2. Fresh Monday session authorizations (distinct RO + paper paths, **same session_id**, scope `aapl_rule_v1_0_14_dte`).
3. Monday discovery/screening under live Webull — authorized separately.
4. No authenticate / paper start / merge / live orders without respective separate owner authorization.
5. Monday readiness still conditional on live Webull terms/quotes/5 distinct cycles and independent approval.

## December 19–20, 2026 — Weekend Monday-readiness correction (PR #25 comment 7874315902)

**Owner instruction:** One cohesive production correction on the PR25 stack for Monday Dec 21 08:00 CT paper readiness. Supersedes expired Dec 18 four-contract activation procedure only; preserve accepted safety. Submit exact SHA + full regression + weighted M4 benchmarks + all blockers. No auth/paper/merge/live without separate owner authorization.

### Friday closeout (item 1) — evidence

- No optionsbeta trading/session PIDs at closeout (only IDE/language-server helpers).
- Prior Dec 18 continuous session ended NO-GO / SESSION path; paper never started; zero paper fills.
- Raw `*6927*` / `raw*` diagnostic snapshots absent under `.local/` (aggregates retained).
- Dated Dec 18 auth expired; orders remain disabled in config.
- Recorded as preflight NO-GO / no paper — not a model failure or proof of edge.

### Functional correction summary

| Area | Change |
|---|---|
| Atomic warmup | `warmup_status` uses owner-loop `SampleView` only; empty/stale tails → `underlying_known=False` (WARMING/UNKNOWN), never floored READY or false SESSION_INSUFFICIENT from store peeks |
| Continuous entry | `scripts/authorized_continuous_session.py` delegates to `python -m optionsbeta.operator session`; dashboard from STARTING via `OwnerSlot` before auth/models |
| Rule scope | `aapl_rule_v1_0_14_dte` / `AAPL-RULE-V1-0-14-DTE-20261219`; AAPL CALL/PUT standard American physical ×100; 0–14 calendar DTE; per-expiry `rule_revision_for_expiry` |
| Screening | `activation/screening.py` — deterministic BBO/IV/freshness/affordability gates; max 5; held/pending reserved; hysteresis |
| Lifecycle | `activation/contract_lifecycle.py` — DISCOVERED/INELIGIBLE/WARMING/READY/DEGRADED; cold sibling cannot block ready peers |
| Preflight | `SUSTAINED_BATCHES_REQUIRED = 5` independent of membership; membership 1–5 |
| Risk/OMS | Unchanged paper 50%/$50, single long, settled cash, no live |
| Monday ops | [docs/MONDAY_20261221_OPS.md](docs/MONDAY_20261221_OPS.md) |

### Author validation (offline; no Webull authentication this turn)

```text
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 643 passed, 14 skipped

OPTIONSBETA_FORECAST_WEIGHTS=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 \
  uv run --locked --extra storage --extra forecast --extra pricing pytest -q \
  tests/test_phase8_loop.py::test_weighted_owner_can_auto_enter_exit_and_liquidate \
  tests/test_phase8_loop.py::test_weighted_delayed_worker_safety_exit_without_stale_buy \
  tests/test_phase8_real_runtime.py::test_weighted_positive_paper_roundtrip \
  tests/test_forecast_weights_local.py tests/test_forecast_benchmark_local.py \
  tests/test_pricing_integration.py
# 10 passed (actual local M4 weights; engineering evidence, not trading evidence)
```

**Exact functional SHA:** `a4faec3381ffc6beec27c49bf0d39c213eb71b03`. Prior stack: `2cd9a53`. Base: `872718a`. Branch: `phase-08-four-contract-warmup` / PR #25.

**Gap closure (explore 8caa96e9):** wired discovery screening when BBOs exist; session READY on ≥1 ready sibling; preflight cycles use ready-set coverage; locked IV/mid series snapshots; StartingOwner exposes `owner_epoch`/`latency`/`submit_command` for `/api/snapshot`.

### Blockers for independent review (together)

1. Independent technical review ACCEPT of this SHA (author cannot self-ACCEPT).
2. Fresh Monday session authorizations (preflight + paper, same session_id, scope `aapl_rule_v1_0_14_dte`) — do not reuse Friday files.
3. Monday discovery/screening freeze under live Webull (authorized separately) — Friday shortlist/expiry is dead.
4. Clean git tree + digest-matching preflight marker at paper handoff.
5. No authenticate / paper start / merge / live orders without respective separate owner authorization.
6. Dashboard STARTING host is loopback-only; confirm token/security on Monday before any remote exposure (none intended).
7. Official SDK chain metadata for Mon 0–14 DTE series must be verified in authorized preflight (not claimed from fixtures).

## December 18, 2026 — Four-contract session correction (for independent review)

**Owner instruction:** Exclude only `1044606927` (illiquid zero bid/size; never accrued option points). Keep four healthy IDs. Set shortlist cardinality / preflight / readiness / report validation to **4/4**. Fix transient underlying warmup diagnostic without inventing readiness. Submit tracked changes for review. No paper activation.

**Measured root cause for `1044606927`:** OCC `AAPL261218C00350000`; snapshot had IV and ask, but `bid=0` / `bid_size=0` → `put_quote` `Update.INCOMPLETE` → suppress; frozen `quote_time` prevented recovery. Evidence: `.local/session_20261218_contract_6927_diag.json`.

**Functional changes (branch `phase-08-four-contract-warmup`):**
- `activation/scope.py`: `SHORTLIST_SIZE = 4`
- Gates/messages in discovery, full_preflight, review, readiness, operator, `real_source` bind use `SHORTLIST_SIZE`
- `real_source._verify_webull_session`: in-app verify before MarketRuntime (no outside-git monkey patch)
- `real_source.warmup_status`: prefer runtime candle **store** over briefly empty `last_view` (no invented bars/option points)
- Tracked runner: `scripts/authorized_continuous_session.py`; `.local/run_dec18_continuous_session.py` is a thin delegate only
- Frozen shortlist (outside git): drop `1044606927` — keep `1044604142`, `1044605620`, `1044605958`, `1044606052`

**Unchanged:** forecasting, pricing, risk caps, execution/OMS, observational 2s/1s policy, no live orders, no market-data persistence. Paper still requires separate authorization after ACCEPT.

**Live process note:** Prior PID on `02dfe28` was left running during authoring; applying this SHA requires a reviewed restart (cannot hot-load). Accumulated IV/mid for the four healthy contracts cannot transfer across process boundary under no-market-data-retention.

## December 17, 2026 — Final paper-trading preparation for December 18 (uncommitted → submit)

**Owner instruction:** Prepare the architecture for a full-session autonomous paper test on 2026-12-18: historical underlying bootstrap, 50% paper risk, continuous lifecycle, dashboard surfaces, integrated validation. Preserve `60757ca` A–G. No fabricated data, no live orders, no unauthorized merge.

**Cohesive correction summary**

| Area | Result |
|---|---|
| Historical underlying M1 | Session-aware bootstrap ≥256 RTH bars; overnight gaps only at verified boundaries; live refresh |
| Option IV/mid | Webull historical option bars lack IV/BBO — retain 32-minute live warmup |
| Paper risk | `HARD_RISK_PCT=50` → $50/$50 on $100; single position; settled cash; no leverage/overnight |
| Lifecycle | `operator session --authorize-read-only`: STARTING→WARMING_UP→READY→in-process preflight→paper rebind without discarding models/RAM context |
| Dashboard | warmup, source_health, field_presence, capital/risk, decisions, latency, positions/PnL |
| Mapping | [docs/PAPER_PREP_20261218.md](docs/PAPER_PREP_20261218.md), [docs/DEC18_VALIDATION_SESSION.md](docs/DEC18_VALIDATION_SESSION.md) |

**Exact SHA for independent review:** `02dfe281405dca908803589b7ac59da8b698a1bd` (functional paper-prep). Branch tip with docs: `9e3255d807dd4dfbca7f6a5a129aa504dbe89f13`.

**Author validation (offline; no Webull):**

```text
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 635 passed, 14 skipped

OPTIONSBETA_FORECAST_WEIGHTS=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 \
  uv run --locked --extra storage --extra forecast --extra pricing pytest -q \
  tests/test_phase8_loop.py::test_weighted_owner_can_auto_enter_exit_and_liquidate \
  tests/test_phase8_loop.py::test_weighted_delayed_worker_safety_exit_without_stale_buy \
  tests/test_phase8_real_runtime.py::test_weighted_positive_paper_roundtrip \
  tests/test_forecast_weights_local.py tests/test_pricing_integration.py
# 9 passed (weighted lifecycle tests clamp to $5 unit-lot for fill assertions; production default remains $50)

uv run --locked python scripts/scan.py
# passed
cd dashboard && npm test && npm run build
# 3 passed; vite build OK
```

**Blockers reported together:** (1) independent review ACCEPT; (2) owner Webull session auths for Dec 18; (3) live verification that Webull returns prior-session RTH bars pre-open; (4) clean tree at paper handoff; (5) no authenticate/merge/live without separate auth. Paper GO remains unauthorized until those clear.

## December 17, 2026 — Continuous operator lifecycle and dashboard source surfaces (owner-requested, uncommitted)

**Status:** Author pass on top of `60757ca` (A–G preserved) and the uncommitted session-aware context / 50% risk changes. Not committed, not independently reviewed. No Webull access was made; every source in the new tests is an offline stub or gated double. Live and broker order submission stay disabled.

**Decision.** Separate `preflight` and `paper` processes discard the warm context: disconnect throws away the same-session IV/premium series (32+ minutes), and the paper process has to start over. The new `operator session --authorize-read-only` keeps one process and one `WebullReadOnlySource` from warmup through paper. Alternatives considered: persisting series between processes (rejected, because no-market-data-retention mode forbids it); attaching the dashboard over IPC to a separate owner (rejected, because the source can't be shared between processes).

**Changes.**
- `execution/real_source.py`: `rebind_authorization(mode=..., authorization_path=...)` re-parses the new session file and only allows `read_only_preflight -> paper_session`, or a same-mode refresh that keeps the same session id. It re-checks dated scope, review and attestation for authenticated sources, then updates the bound mode, session id and path. It never stops the runtime thread or clears the bootstrap or series. Anything else fails closed and leaves state unchanged. `health_status()` returns connection aggregates only (session-id presence as a boolean, never the id).
- `execution/owner.py` / `real_owner.py`: optional `kronos=`/`chronos=` (both or neither). When injected, `_run_loop` skips `load_fixture_models`. `resource_stats` adds `book_update_gaps`, `arrivals_deduped` and `frames_coalesced`. The pump thread, which is the only sampler, caches warmup and field-presence aggregates at most once per second. The owner snapshot path (every 250 ms) never walks source series.
- `dashboard/snapshot.py`: `warmup`, `warmup_computed_utc_ns`, `source_health` and `field_presence` are `null` when the owner has no real source. `dashboard/__main__.py`: `serve_owner()` is extracted. Paper sessions load models by default unless `OPTIONSBETA_FORECAST_WEIGHTS` overrides it.
- `operator/__main__.py`: `cmd_preflight` is split into `_preflight_gates`, `_warm_models_or_fail` and `_preflight_on_source`. Behaviour is unchanged, and preflight still disconnects. `cmd_session` flow:
  1. Same gates as preflight. Warm the models once, connect, and print JSON warmup lines (aggregates only) on every state change and every 30 s.
  2. Run the in-process 5/5 full-load preflight. On failure, disconnect and exit 2 (the warm context is discarded).
  3. On success, print `preflighted_awaiting_paper`. Keep sampling so the series stay contiguous, and poll `--paper-authorization`, `OPTIONSBETA_PAPER_AUTHORIZATION_PATH` or the session path for a `paper_session` file. If the bound read-only authorization expires first, fail closed.
  4. When paper authorization is present: readiness must be GO (otherwise refuse), then `rebind_authorization`, then start `RealRuntimeOwner` (simulated paper routing, injected warm models) on the same source, and serve the dashboard in-process. Entries still need an explicit dashboard `trading_start`.
- `dashboard/src`: top bar shows Webull connection, warmup state, cash and reserved. A new panel shows source health, warmup aggregates and reasons, last decision kind and reasons, pump counters, and a per-stage latency p50/p95 table. Missing values display as `unavailable`.
- `tests/test_audit_7820974049.py`: the waiter source-inspection now covers `cmd_preflight` plus `_preflight_on_source`. The assertions are unchanged.

**Validation (offline):**

```text
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q \
  tests/test_continuous_session.py tests/test_session_aware_context.py tests/test_phase8_dashboard.py \
  tests/test_audit_7820974049.py -x --tb=short
# 69 passed
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 635 passed, 14 skipped, 1 warning
cd dashboard && npm run build && npm test
# tsc + vite build OK; 3 passed
```

**Unverified / remaining.** `cmd_session` has not been run end to end against Webull. Stub tests cover warmup progress, SESSION_INSUFFICIENT, awaiting paper and rebind, but not owner start on a real source. Readiness at handoff still needs a clean git tree and a digest-matching preflight report, so an uncommitted tree is NO-GO at the paper handoff. If the same authorization path is rewritten from preflight to paper mode, the rewrite is detected on the next poll. A malformed rewrite fails closed and discards the context. Independent review is still required.

## December 17, 2026 — Session-aware historical underlying M1 bootstrap (owner-authorized architecture change, uncommitted)

**Status:** Author pass on top of `60757ca` (A–G preserved), not committed, not independently reviewed. Owner authorized this change for Dec 18 paper prep. No Webull access was made; all tests use synthetic or gated-double bars.

**Decision.** Before this pass, the underlying needed 256 same-session M1 bars, so READY was impossible before about 13:46 ET. Now underlying context may use trailing verified RTH bars across sessions. Bars are contiguous within a session. The only admitted gap runs from a session's `close_ns` to the open of the immediately next verified regular session (overnight, weekend or holiday). This lets the underlying be ready before the open from Webull historical RTH bars. Option series are unchanged: Webull OpenAPI option history is trade OHLCV only (no historical IV, bid/ask or mid), so IV and premium stay same-session live observations. They need at least 32 contiguous points aligned to the trailing candle ends, and earliest READY is the open plus 32 minutes. Alternatives considered: keep same-session-only (rejected, no Dec 18 READY before 13:46); fill or forward-carry missing minutes (rejected, fabricates bars); seed option IV from option trade OHLC (rejected, trade prints are not IV or mid).

**Changes.**
- `market_data/sessions.py`: `next_regular_session`, `previous_regular_session`, `bar_session`, `m1_follows` (session-aware continuity) and `last_rth_minute_end`.
- `intelligence/leakage.py`: each candle must lie in a verified regular session; continuity uses `m1_follows`; the latest candle must be in the cutoff session. Option points must lie in the cutoff session, keep M1 spacing and stay aligned to the trailing candle ends, with the endpoint in session and `min_context_bars` points.
- `market_data/candles.py`: `completed_historical_bars` parses multi-session RTH bars (rejects non-RTH rows, future rows and conflicts; a missing minute or non-boundary gap raises `BarGap` and maps to INCOMPLETE). `CandleIngestor.bootstrap_context` keeps the trailing `context_bars`; the tail must be the latest complete RTH minute, and today must be complete when in session. `refresh` keeps prior-session bars, still requires today's bars complete, appends onto a verified stored tail and rebuilds when the stored tail predates the response. `BarCoverage` gains `source`, `context` and `prior_session` counts. The request count stays 390, because a last-N RTH query of 390 covers at least one full prior session (at least 256). It is not raised to an unverified value.
- `market_data/runtime.py`: loop-only `bootstrap_underlying_context` (idempotent; resolves identity through the stock snapshot if stream recovery has not run). A bar lock serializes it with the bar loop. `candles()` serves a verified bootstrap out of session and requires the stream in session. Out of session, the bar loop reseeds a cleared bootstrap at most once per minute.
- `activation/warmup.py`: `session_aware_bar_count`; states `STARTING`, `WARMING_UP`, `READY` and `SESSION_INSUFFICIENT` (`COLD`, `INGESTING` and `CONTEXT_PARTIAL` remain enum aliases). Pre-open is `WARMING_UP` with earliest READY at the open plus 32 minutes. This also fixes an off-by-one in the earliest-ready estimate at exact minute boundaries.
- `execution/real_source.py`: authenticated connect calls the bootstrap on the runtime loop after universe and shortlist binding, before sampling. A failure is non-fatal and its counts are kept in `bootstrap_coverage`. `warmup_status` reports the session-aware underlying count plus `underlying_source` (`historical_bootstrap` or `live`). Option points count only over today's live bars.

**Validation (offline):**

```text
uv run --locked --extra storage pytest -q tests/test_candles.py tests/test_audit_7820974049.py \
  tests/test_m1_option_series.py tests/test_session_aware_context.py -x --tb=short
# 59 passed
uv run --locked --extra storage pytest -q
# 626 passed, 14 skipped, 1 warning
```

**Unverified / remaining.** It is not yet verified that Webull returns prior-session RTH M1 bars before the open for a last-N `RTH` query, or that the documented `count` ceiling allows more than 390. A minute missing from a prior session within the 390-row response blocks underlying context until that minute leaves the window (fail closed). Pre-open shortlist binding still depends on stream identity recovery. `docs/AUTHORIZED_WEBULL_PREFLIGHT.md` F4 (READY not before about 13:46) and the dashboard and lifecycle displays have not been updated to the new states.

## December 17, 2026 — Audit 7820974049 consolidated real-data integration correction (PR #24)

**Status:** Corrections for audit [7820974049](https://github.com/heyronith/options/pull/24#issuecomment-7820974049) findings A–G submitted on `phase-08-real-activation` (base `1b21a50`) for independent review on [PR #24](https://github.com/heyronith/options/pull/24). Full finding→correction→test map: [docs/AUDIT_7820974049.md](docs/AUDIT_7820974049.md). Operator runbook: [docs/AUTHORIZED_WEBULL_PREFLIGHT.md](docs/AUTHORIZED_WEBULL_PREFLIGHT.md). Dec 18 session prep: [docs/DEC18_VALIDATION_SESSION.md](docs/DEC18_VALIDATION_SESSION.md). This is an author pass, not an independent review ACCEPT. **Paper GO is still unauthorized.** After independent review ACCEPT of the exact committed SHA, a separately authorized real read-only preflight must reach same-session warmup `READY`, complete 5/5 valid batches with `pipeline_ok`, and leave a digest-bound marker that readiness accepts. No authenticated Webull access, orders, market-data persistence, licensing work, strategy features, merge, or financial-limit changes in this pass. No market data was fabricated; every test book is a labeled gated or synthetic double.

**Exact SHA for independent review:** `60757ca021020ae05cbd015bf770cc090bc59067` (functional A–G correction). Doc follow-ups that only bind this SHA live on the same branch tip.

### Finding → file map

| Finding | Correction | Files |
|---|---|---|
| A | `OptionAuxiliary` on `Observation`; BBO-only quote identity; IV status present/missing/invalid; field-presence aggregates (raw/normalized/admitted/consumed); storage bridge reads aux | `market_data/state.py`, `market_data/field_presence.py`, `broker/webull_read_only.py`, `storage/runtime_bridge.py`, `execution/real_source.py` |
| B | Causal M1 IV/premium grids; continuous ingest; warmup states + 256/32 same-session counters; no prior-session fill | `execution/real_source.py`, `activation/warmup.py`, `operator/__main__.py` |
| C | `request_id` includes `contract_id`; `_obs_ident`/`_quote_key` bind instrument; ATM discovery; `bind_frozen_shortlist` | `intelligence/freeze.py`, `execution/owner.py`, `activation/discovery.py`, `market_data/runtime.py`, `execution/real_source.py` |
| D1 | Immutable `SampleView` captured by `MarketRuntime.atomic_sample_view` on the runtime loop (monitor, then measure, then candles, without yielding). `WebullReadOnlySource` reaches it only through `run_coroutine_threadsafe`, with a 2 s timeout that fails closed. Freezing requires coverage from the same view. `cmd_preflight` waits through `source.sample` and warmup status, never raw `runtime.measure/candles` | `market_data/runtime.py`, `intelligence/freeze.py`, `execution/real_source.py`, `operator/__main__.py` |
| D2 | Pump delivers per-instrument `BookUpdate`s through a bounded queue without bumping the admission generation. Identical arrivals (liquidity identity + availability) dedupe. At most one decision frame is in flight and only the newest waiting frame is kept. Held and pending books always update. The per-candidate `admit_quote` that starved the generation is removed | `execution/owner.py`, `execution/real_owner.py`, `execution/real_pipeline.py` |
| D3 | `_process_frame` keeps the sample/freeze `request.mono_ns`; queue wait counts against request age | `execution/owner.py`; gated test helpers stamp mono to match the replay clock (`execution/real_source.py::gated_real_frame(mono_ns=)`, `tests/test_phase8_real_runtime.py::_later`) |
| D4 | Source and quote-change stamps that lead receipt or now by more than 150 ms make a book not observationally fresh. `source_change` books with receipt − provider event over 2 s are not fresh. No as-of time is invented | `execution/fixture_pipeline.py` (`source_stamps_ok`), `strategy/score.py` |
| D5 | No `now_ns` fallback when a publication stamp is missing (the contract abstains). Paired post-inference clocks. All contracts are forecast first (reusing the underlying Kronos result), then priced. Forecast and pricing stage times are measured and `underlying_reuses` is recorded | `execution/real_pipeline.py` |
| E1/E2 | Per-instrument book map. Health, pending BUY, held SELL, marks, and `manage_exits` use only the instrument's own book (`book_for_instrument`). A book for another contract is never used as a fallback | `execution/owner.py`, `execution/paper_runtime.py`, `execution/real_owner.py` |
| E3 | `_after_score` keeps a candidate score only. It becomes `_entry_score` only after an approved, submitted entry for the same instrument, and is cleared only when that instrument goes flat after an exit | `execution/real_owner.py` |
| E4 | `_forecast_still_clears` scores at an explicit clock (or the causal publication time), only at `held_horizon`. Missing horizon, a clock before publication, or a stale book returns `None` (missing evidence), never a false reversal | `strategy/engine.py`, `strategy/score.py` (`horizons=`) |
| E5 | `require_authorized_session` re-parses the authorization with expiry and mode and checks the session ID. Owner health and the pump re-check authorization, attestation, and permissions (throttled to 1 s) | `execution/real_source.py`, `execution/real_owner.py` |
| E6 | Books for every contract, held first, are delivered even when no decision frame can be frozen (IV or model not ready) | `execution/real_source.py` (`sample_cycle`) |
| F1 | Warmup states `COLD`, `INGESTING`, `CONTEXT_PARTIAL`, `READY`, `SESSION_INSUFFICIENT`, with same-session underlying M1 count vs 256 and per-contract contiguous option M1 points vs 32. Preflight waits until `READY` or the authorization's expiry. `SESSION_INSUFFICIENT` is a NO-GO that reports actual counts; it becomes final only after candles have arrived, at session end, or after a 60 s settle period, so slow initial candle loading cannot cause a false verdict. Prior-session bars are never used | `activation/warmup.py`, `execution/real_source.py` (`warmup_status`), `operator/__main__.py` |
| F2 | Separate routing-disabled risk/OMS diagnostic on labeled gated double books in a throwaway store: one approved entry; stale-health, identity-mismatch, trade-cap, and second-position rejections, each checked for its intended reason. `risk_exercised` is recorded apart from paper authorization. `risk_independent` is renamed to `risk_scored_with_flat_book_assumption`. Sustained 5/5 batches with p50/p95/p99/max wall latency, sample size, backlog, and abstention, decision, and reason-category counts only | `activation/risk_diagnostic.py`, `activation/full_preflight.py`, `operator/__main__.py` |
| F3 | The marker `.txt` requires `pipeline_ok`, `completed_contracts`, `abstention_class`, `decision_kind`, `session_date`, `expiry`, frame and decision digests, `sustained_valid_batches`, and `risk_exercised`. Parsing rejects anything short of `pipeline_ok=true`, 5 contracts, 5/5 batches, an allowed outcome consistent with its decision kind, risk exercised, and a `session_date` matching execution. Readiness also blocks on a stale-session artifact, an execution time ahead of the clock, an expiry mismatch, missing current inputs digest, scope or session-date mismatch with the paper authorization, and an unclean tree | `activation/review.py`, `activation/readiness.py`, `operator/__main__.py` |
| F4 | Warmup window: 256 M1 bars from 09:30 ET means no `READY` before about 13:46 ET, and at least 32 minutes of live ingest per contract are also needed. The Dec 18 expiry means the next window must be planned before that day's regular close, otherwise G5 for the next monthly. No silent roll | `docs/AUTHORIZED_WEBULL_PREFLIGHT.md` |
| Tests | Regressions for all of the above | `tests/test_audit_7820974049.py` (new, 23 tests); updated `tests/test_phase8_real_runtime.py` |

### Author validation (offline; no Webull)

```text
uv run --locked --extra storage --extra forecast --extra pricing pytest -q \
  tests/test_phase8_real_runtime.py tests/test_phase8_loop.py tests/test_m1_option_series.py \
  tests/test_market_data_primitives.py tests/test_audit_7820974049.py -x --tb=short
# 130 passed, 3 skipped (weight-gated)

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 605 passed, 14 skipped (weight-gated and R2-live), 1 warning

OPTIONSBETA_FORECAST_WEIGHTS=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 uv run --locked \
  --extra storage --extra forecast --extra pricing pytest -q \
  tests/test_phase8_real_runtime.py tests/test_phase8_loop.py tests/test_audit_7820974049.py -k "weighted or weight"
# 3 passed (local pinned weights; gated test-double frames, not market data)

OPTIONSBETA_FORECAST_WEIGHTS=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 uv run --locked \
  --extra storage --extra forecast --extra pricing pytest -q tests/test_forecast_benchmark_local.py \
  tests/test_forecast_integration.py tests/test_forecast_replay.py tests/test_forecast_weights_local.py \
  tests/test_pricing_integration.py
# 10 passed

uv run --locked python scripts/scan.py
# index and reachable history scan passed

GitHub CI on tip 39e4a96 (includes docs binding correction SHA 60757ca):
# push  https://github.com/heyronith/options/actions/runs/50167453135  SUCCESS
# pull_request https://github.com/heyronith/options/actions/runs/50167460939  SUCCESS
```

### Remaining blockers (honest)

- **No real validation of these corrections.** The new `cmd_preflight` path (warmup wait, risk diagnostic, 5/5 batches, new marker fields) has only static and unit coverage. It has not run end to end against Webull, and doing so needs a new per-attempt owner authorization.
- **Latency budget unmeasured on real data.** Because `request.mono_ns` is now preserved, the 2 s request age covers queue wait plus five-contract inference. If real five-contract compute exceeds 2 s, every contract will honestly abstain and preflight will NO-GO. Real p50/p95/p99 are unknown until an authorized run.
- **The risk/OMS diagnostic uses a double.** It drives the accepted `PaperRuntime`/`PaperAdapter` path on labeled gated books in a throwaway store. It shows the gates fire; it is not evidence about live quotes or broker behavior.
- **Warmup timing.** Same-session `READY` is not possible before about 13:46 ET, plus at least 32 minutes of option ingest. The current scope expires 2026-12-18, so the only remaining window is that day before regular close; otherwise G5 for the next monthly. No silent roll.
- **Preflight backlog metric is structurally zero** because batches run sequentially in preflight. Runtime coalescing and dedupe counters (`frames_coalesced`, `arrivals_deduped`, `book_update_gaps`) exist on the owner but are not yet exported to the preflight report.
- Independent review ACCEPT of the exact submitted SHA is required before any authorized Dec 18 preflight. PRs #23/#24 remain unmerged; merge is unauthorized.
- Dec 18 session prep (timing, auth templates, commands): [docs/DEC18_VALIDATION_SESSION.md](docs/DEC18_VALIDATION_SESSION.md). No authentication until owner authorizes that attempt.

## December 17, 2026 — Authorized read-only Webull discovery + full-load preflight on `1b21a50`

**Owner authorization:** One real Webull read-only discovery session and one full-load read-only preflight on commit `1b21a509a801dbb3fece38eb54d8eb3f9a97d7c9`, scope `dated_aapl_monthly_20261218`, before December 18 regular close. No real-money orders, no market-data persistence, no paid services.

### Session outcomes (measured)

| Session | ID | Auth | Result |
|---|---|---|---|
| Discovery | `webull-discovery-20261217-1` | `session_verified` | Shortlist frozen (5 Webull instrument IDs); `universe_n=240`; elapsed ~89.3 s. Discovery is not readiness GO. |
| Preflight | `webull-preflight-20261217-1` | `session_verified` | **NO-GO** / `success=false`. All five frozen contracts observed; Kronos+Chronos warmed (`model_warm_s=2.514`); `health_ok=true`, `load_ok=true`, routing disabled, orders=false, market_persistence=false. Pipeline failed: `observed IV is missing`; `completed_contracts=0`; `decision_kind=ABSTAIN` / `missing_evidence`. `sample_wait_s=95.069`. |

Frozen shortlist identities (numeric Webull IDs): `1044604142`, `1044605620`, `1044605958`, `1044606052`, `1044606927`. Digests recorded in `.local/preflight_result.json` / `.local/preflight_report.failed.json` (outside git). Shortlist digest `5a4dc94b7e028ba0a69e8af516f0d1467daba021337583b713222aea84cd0cdc`.

### Operational notes

- Tracked tree held at authorized SHA for the live runs. Outside-git runner `.local/run_authorized_webull_sessions.py` preserved the frozen shortlist across the preflight attempt and pinned sampling to those five IDs after an earlier preflight abort (`SourceRejected: observed contracts are outside the frozen five-contract shortlist`) when MarketRuntime selection differed from the freeze.
- In-app `verify_session` approval required for both sessions.
- Failures write `.failed.json` only; no success preflight artifact claimed.
- This record is measured validation evidence, not independent ACCEPT and not paper-session or live-money authorization. Readiness remains **NO-GO** until a successful strict full-load preflight (complete healthy per-contract marks including observed IV) and remaining readiness gates.

### Safety invariants observed

`live_routing=false`, `orders=false`, `market_persistence=false`, `open_positions=0`, `routing_disabled=true`, `risk_independent=true`. No orders submitted. No market-data persistence. No paid services used.

## December 17, 2026 — HOLD 7819275429 strict preflight predicate and local attestation

**Owner instruction:** Implement focused corrections in comment 7819275429. Create the local owner attestation using authorization already provided (no further licensing/document requests). Correct preflight success criteria and configuration validation. Prioritize actual Webull connectivity/discovery/full-load validation under a separately authorized read-only session. Avoid unnecessary features or repetitive synthetic testing. Next deliverable must be measured real-market-data readiness evidence.

### Review and merge status

Independent HOLD: [PR #24 comment 7819275429](https://github.com/heyronith/options/pull/24#issuecomment-7819275429) on prior head `46dbf4b69a4b467f7ca576433d718b82871dfb84`. PR #23 remains OPEN/unmerged at accepted `fce61d61c9172cc3eda13696c2cc51cd6913148c`. PR #24 remains OPEN. Merge of either PR is unauthorized. Not live-money authorization. No authenticated Webull access in this author pass.

### Local artifacts (outside git)

Created from the owner’s prior confirmation under amendment 7818703537 — not a new paperwork request:

- `.local/owner_attestation.txt` — internal authorization basis for no-retention paper/preflight
- `.local/verified_inputs.txt` — verified fee/rate/dividend inputs for paper simulation

Defaults resolve to these paths when env vars are unset. G1 remains locked.

### Preflight false-positive fixed

- Warm Kronos **and** Chronos before sampling current frames.
- `health_ok` requires both models + 256-context load.
- `pipeline_ok` / `success` require all five frozen contracts with complete healthy forecast/pricing, paired end-clock score, routing disabled.
- Missing-evidence `ABSTAIN` is failure; legitimate `NO_TRADE` or `RESEARCH_PAPER_CANDIDATE` after complete marks may pass.
- Digests hash actual attestation/inputs/shortlist/config content; readiness re-compares current digests + clean tree.
- Success report written only on success; failures write `.failed.json` and delete success artifacts.
- Frozen shortlist identity preserved on full-load preflight; `read_only_discovery` + `operator discover` allow discovery without a preexisting shortlist (not GO).

### Author validation

```text
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 564 passed, 14 skipped, 1 warning

uv run --locked python scripts/scan.py
# index and reachable history scan passed

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator readiness
# NO-GO. Attestation/inputs established from .local; remaining blockers are
# missing frozen shortlist, session authorization, independent review ACCEPT
# for exact SHA, and digest-bound authenticated preflight.
# Next: separately authorize read_only_discovery and/or read_only_preflight
# on the reviewed revision (docs/AUTHORIZED_WEBULL_PREFLIGHT.md).
# No licensing probes. No orders. No synthetic readiness claim.
```

## December 17, 2026 — HOLD 7818703537 owner attestation policy amendment and per-contract readiness

**Owner instruction:** Implement the owner-authorized policy amendment and remaining technical corrections in review comment 7818703537. Remove the internal independent licensing-evidence requirement for personal no-market-data-retention paper trading; accept owner confirmation as the internal authorization basis; stop unnecessary licensing investigations; complete contract-specific forecasting/selection/pricing/execution and operational readiness validation; prioritize actual Webull market-data validation over repetitive synthetic testing; preserve accepted components, financial risk limits, and execution safety. Immediate deliverable: functional system ready for its first authorized real-data paper-trading session.

### Review and merge status

Independent HOLD: [PR #24 comment 7818703537](https://github.com/heyronith/options/pull/24#issuecomment-7818703537) on prior head `40992aaf4e98063d64ac8edd88752f970c805e40`. PR #23 remains OPEN/unmerged at accepted head `fce61d61c9172cc3eda13696c2cc51cd6913148c`. PR #24 remains OPEN pending independent re-review. Merge of either PR requires explicit owner authorization. This record is author correction, not independent review. This is not live-money authorization.

### Policy amendment 7818703537

- Versioned plan: `docs/POLICY_AMENDMENT_7818703537.md`. Owner confirmation is the internal authorization basis for narrow `no_market_data_retention` paper/preflight only.
- Explicit non-claims: not independent verification of Webull terms; not a manufactured provider grant; not G1; does not waive actual access/rate/auth restrictions; does not authorize persistence, R2, live orders, or PR merge.
- `evaluate_permissions` establishes transient processing + operational records from a validated owner attestation file (`OPTIONSBETA_OWNER_ATTESTATION_PATH`). Forged entitlement JSON does not unlock.
- Operator `entitlement` probe is stopped. `docs/AUTHORIZED_WEBULL_PREFLIGHT.md` now requests authenticated full-load preflight after attestation, not licensing probes.

### Per-contract forecast / price / score / OMS

- Cycle candidates keep contract-specific `ForecastRequest` / IV / premium histories (no primary-series reuse).
- Each shortlist contract is independently Chronos/CRR bound, then scored alone via `score_bound_research`; winners compared with `research_tie_break_key`.
- OMS / last_frame / exit path bind the winner’s contract and current executable quote; held-contract exit uses that contract’s independent later compute.
- Session mode/session-id rechecked while connected.

### Full-load preflight

- `run_full_load_preflight` runs model/price/score with routing disabled and writes attestation/config/shortlist/decision digests.
- Operator `preflight --authorize-read-only` requires owner attestation, 256-context sample, five-contract shortlist, and digest-bound report (+ `.full.json`).

### Author validation

Observed on this working tree before commit. Authenticated Webull access was not performed in this pass.

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 563 passed, 14 skipped, 1 warning

uv run --locked python scripts/scan.py
# index and reachable history scan passed

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator readiness
# NO-GO. Honest blockers include missing owner attestation (7818703537),
# unfrozen shortlist, missing verified inputs, missing session authorization,
# missing independent review ACCEPT for exact SHA, missing digest-bound preflight.
# Next bounded request: owner attestation file + authenticated read-only full-load
# preflight (docs/AUTHORIZED_WEBULL_PREFLIGHT.md). No licensing probes. No orders.
```

Defaults remain offline/mock; live orders, R2, and real persistence stay off. Financial limits unchanged.

## December 17, 2026 — HOLD 7816206618 genuine activation path; metadata-only entitlement procedure submitted

**Owner instruction:** Resolve remaining activation requirements in review comment 7816206618. Prioritize the functional real-market-data path and eliminate circular activation dependencies. Prepare an independently authorized, read-only Webull entitlement verification procedure without requiring licensing documents. Complete the genuine five-contract market-data pipeline, session enforcement, and position-management integration. Preserve accepted components. Do not expand architecture or add strategy features. Submit complete offline validation evidence and the exact requirements for authorized Webull preflight.

### Review and merge status

Independent HOLD: [PR #24 comment 7816206618](https://github.com/heyronith/options/pull/24#issuecomment-7816206618) on exact then-head `1b33a7c50026a728ca38dc855a34ac95e4a9f853`. PR #23 remains OPEN/unmerged at accepted head `fce61d61c9172cc3eda13696c2cc51cd6913148c`. PR #24 remains OPEN pending independent re-review. Merge of either PR requires explicit owner authorization. This record is author correction, not independent review.

### Circular activation removed

- `entitlement` operator mode connects for metadata only. It does not require `genuine_execution_permitted` and cannot sample market observations.
- Permission evaluation parses a validated entitlement metadata JSON schema. It no longer hard-codes false when validated grants exist. Owner attestation remains attestation-only and never unlocks processing or operational retention.
- If a metadata probe finds no provider fields for non-display processing or operational-record retention, the limitation is recorded as unavailable and genuine execution stays NO-GO. No licensing documents are requested. G1 still gates real persistence.
- Market-data `preflight` is distinct from shortlist discovery. After processing permission is established, it measures load/health and writes a digest-bound preflight report (SHA, scope, shortlist/inputs/entitlement/config digests, clean tree). Exact authorization requirements: `docs/AUTHORIZED_WEBULL_PREFLIGHT.md`.

### Genuine five-contract source and runtime

- Genuine samples bind the frozen shortlist, shared `real-operator` clock domain, context bars 256, and per-contract IV/premium histories with reobservation handling. Outside-shortlist identities fail closed. Held contracts are prioritized. Decision cycles attach available shortlist candidates for the accepted deterministic tie-break.
- Owner provenance rejects cross-kind frame injection. Gated and genuine storage roots are isolated (`.local/gated-operator` vs `.local/real-operator`).
- Source-pump faults are latched through `call_on_owner` / `halt_new_entries` on the owner thread. Session authorization is re-checked continuously. Runtime thread failure clears connected state.
- Forecast-reversal exits bind to the held instrument, first-fill/entry horizon, and a genuinely later complete publication (`entry publication < later cutoff <= later publication <= now`), then call `manage_exits(..., forecast_still_clears=...)`. Missing later evidence is not reversal. Independent time/risk/emergency/session exits remain.

### Author validation

Observed on this working tree before commit. This is author validation, not independent review. Authenticated Webull access was not performed.

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 559 passed, 14 skipped, 1 warning (ssl.PROTOCOL_TLS deprecation in tests/test_sdk.py)

HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 \
  uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 571 passed, 2 skipped (live R2), 1 warning

cd dashboard && npm test && npm run build
# 2 frontend tests passed; production bundle index-aSVwv-oQ.js 227.10 kB, gzip 70.84 kB

uv run --locked python scripts/scan.py
# index and reachable history scan passed

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator readiness
# NO-GO. Honest blockers: no validated entitlement metadata report; unfrozen shortlist;
# missing verified inputs; missing per-session authorization; missing independent review;
# missing digest-bound authenticated preflight report.
# Next bounded request: metadata-only entitlement probe (docs/AUTHORIZED_WEBULL_PREFLIGHT.md).
# No market collection and no orders in that request.
```

Defaults remain offline/mock; live orders, R2, and real persistence stay off.

## December 17, 2026 — HOLD 7813353335 functional real-data runtime submitted; genuine paper session remains NO-GO

**Owner instruction:** Resolve the consolidated independent activation-engineering HOLD in PR #24 review comment 7813353335. Complete the functional real-data trading runtime rather than configuration gates, placeholder commands, or readiness reports. Reuse independently accepted Phase 8 execution mechanisms. Implement functional Webull connectivity, market-data ingestion, automated paper execution, operational controls, and dynamic readiness validation. Evaluate no-market-data-retention mode. Do not request licensing documents again or fabricate permissions. Complete available offline engineering and integration tests before requesting authenticated validation authorization. Preserve financial and safety constraints.

### Review and merge status

Independent HOLD: [PR #24 comment 7813353335](https://github.com/heyronith/options/pull/24#issuecomment-7813353335) on exact then-head `dcbf9c522148263f6d9c7a936bd039b1c891d9e5`. PR #23 remains OPEN/unmerged at accepted head `fce61d61c9172cc3eda13696c2cc51cd6913148c`. PR #24 remains OPEN pending independent re-review. Merge of either PR requires explicit owner authorization. This record is author correction, not independent review.

### Functional runtime

Implemented without authenticating Webull, without persisting REAL market rows, and without enabling live orders:

- `RealRuntimeOwner` now subclasses the accepted `FixtureRuntimeOwner`. Generation-bound quote admission, digest/causal admission, independent quote/clock/stop processing during slow compute, BUY entry-health versus independent SELL, persist-intent-before-effect, recovery latch, bounded queues, and fail-closed unproven mutation are inherited rather than reimplemented.
- `WebullReadOnlySource` uses the existing read-only client and `WebullReadOnlyAdapter`. Offline tests inject a fake GET transport at that adapter interface. Authenticated login is implemented and remains gated by session authorization, independent review of the exact SHA, and established processing/operational permissions.
- A bounded source pump samples admitted frames into the owner quote and frame queues. Disconnect fail-closes new entries.
- Genuine dashboard/paper start binds verified fee/rate/dividend inputs and dated scope, uses dedicated `.local/real-operator` storage with the accepted OS root lock, and attaches the Webull source only after permission and authorization gates. Current genuine start remains closed.
- Gated `--gated` paper/dashboard modes use labeled `gated_test_double` frames and are distinct from genuine Webull observations. Live gated samples restamp to the current clock so observational freshness can admit them. Frozen ReplayClock tests keep the 2026-12-14 session window against the dated 2026-12-18 expiry so remaining-time structural marks match the accepted fixture scoring scenario. Accepted `disagreement_exceeds_spread` is unchanged.
- Operator `stop`, `emergency`, `recover`, and `report` call the authoritative owner through authenticated loopback IPC and report the actual acknowledgement or live session snapshot. An unavailable owner is NO-GO. `recover` issues `session_recover` and reports actual reconciled/recovery state.
- Discovery preflight can discover a five-contract shortlist without a pre-frozen list, then freeze before paper. Dated scope does not auto-roll. After the reviewed 2026-12-18 AAPL monthly expires or changes, independent G5 review is required before the next dated monthly.
- Readiness derives GO/NO-GO from current SHA, dated scope, frozen shortlist, verified inputs, session authorization, independent review artifact, actual preflight report path/load-health fields, retention evaluation, and committed safety defaults. Satisfied local gates are omitted. Hardcoded unconditional blockers are not retained when those local artifacts are present.

### Retention evaluation

Requested paper path is `no_market_data_retention`: read-only Webull, transient RAM market inputs and forecasts, internal paper simulation, no quote/bar/derived persistence, no raw logs, no R2. Owner attestation is recorded as attestation and is not accepted G1 evidence. G1 still gates real persistence.

Authenticated Webull account/entitlement metadata was not read because authenticated access is unauthorized in this engineering pass. No local machine-readable entitlement or account-permission record was found. Transient processing permission and minimum durable operational-record permission are therefore not independently established. No-retention mode does not by itself authorize ephemeral use or operational retention. If those permissions cannot later be established from authoritative metadata, genuine execution remains NO-GO. RAM-only unsafe execution and synthetic relabeling are not used.

Gated labeled doubles may persist labeled capture sidecars for durable exact replay. Genuine provenance uses `OPERATIONAL` journal seals for OMS/recovery records and does not use `TRUSTED_SYNTHETIC`. No-retention mode writes metadata-only operational sidecars, reports market-data replay unavailable, and recovers accounting from permitted operational records. Capture-mode exact replay reopens durable sqlite events and sidecars, reconstructs frames, and compares admission effects plus fill traces.

### Remaining genuine-session blockers

`python -m optionsbeta.operator readiness` is **NO-GO**. Current honest blockers include: processing/operational-record permission not independently established; unfrozen shortlist unless a local freeze file is present; missing verified inputs unless supplied outside git; missing paper-session authorization; missing independent activation review artifact for the exact SHA; missing authenticated preflight report. Dated AAPL monthly expiry remains 2026-12-18. Financial limits remain simulated `$100`, 5%/5% caps, one pending/open position, settled cash, long single-leg only, no overnight/leverage/short/forced trades.

Authenticated validation is not requested by this engineering submission.

### Author validation

Observed on this working tree before commit. This is author validation, not independent review.

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 554 passed, 14 skipped, 1 warning (ssl.PROTOCOL_TLS deprecation in tests/test_sdk.py)

HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 \
  uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 566 passed, 2 skipped (live R2), 1 warning
# Weighted positive real-data paper roundtrip produced a candidate, fill, and exit on labeled gated frames.

cd dashboard && npm test && npm run build
# 2 frontend tests passed; production bundle index-aSVwv-oQ.js 227.10 kB, gzip 70.84 kB

uv run --locked python scripts/scan.py
# index and reachable history scan passed
git check-ignore .env
# .env is ignored

uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard \
  python -m optionsbeta.operator readiness
# NO-GO. Honest current blockers: processing/operational-record permission not independently established;
# unfrozen shortlist; missing verified inputs; missing per-session authorization;
# missing independent activation review; missing authenticated preflight report.
# Dated scope remains valid through the reviewed 2026-12-18 AAPL monthly.
# Authenticated validation is not requested.
```

Defaults remain offline/mock; `dashboard.enabled=false`, paper/order/live submission off, collection/R2/real persistence off. No live orders. No authenticated collection.

## December 17, 2026 — Offline real-data activation engineering submitted; paper session remains NO-GO

**Owner instruction:** Phase 8 fixture engineering is independently ACCEPTED at exact head `fce61d61c9172cc3eda13696c2cc51cd6913148c`, review comment 7812162520. Upon owner merge authorization, merge the accepted head and verify `main`. Proceed immediately with remaining offline real-data activation engineering under comment 7811146145. Do not reopen accepted engineering without a demonstrated regression. Complete remaining implementation, integration, operational commands and readiness checks possible without authenticated Webull access. Consolidate missing G1 evidence and final activation requirements. Preserve financial limits and safety controls.

### Merge status

Independent scoped engineering ACCEPT: [PR #23 comment 7812162520](https://github.com/heyronith/options/pull/23#issuecomment-7812162520) on exact head `fce61d61c9172cc3eda13696c2cc51cd6913148c` / base `c3e67ede13b1a91a2ce55b6b8484ba842d60feee`. PR #23 remains OPEN and unmerged. Merge requires explicit owner authorization of that exact head. This activation work is on `phase-08-real-activation` from the accepted fixture head. It is a separate activation branch, not additional scope on fixture PR #23. After authorized merge, the activation PR must target the resulting `main`.

### Offline activation engineering

Implemented without authenticated Webull access, without persisting REAL rows, and without enabling live orders:

- Validated real-observation forecast/pricing path beside the accepted fixture path. Fixture freeze, leakage, worker admission, and `FixtureRuntimeOwner` still reject nonsynthetic frames. Real requests require complete observed M1 candles and admitted real or gated-test series provenance. Gated adapter tests use labeled `gated_test_double` frames, not genuine Webull observations.
- `RealRuntimeOwner` is separate from `FixtureRuntimeOwner`. It keeps one timestamped owner, paired UTC/monotonic clocks, bounded queues, independent clock/risk/session/emergency exits, and fail-closed restart recovery. Scoring uses `score_bound_research` with `research_mode="real"` and rejects synthetic fee schedules. Paper fills remain internal `conservative_limit_v1`. No Webull order adapter.
- Operator commands: `readiness`, `dashboard`, `warmup`, `preflight`, `paper`, `stop`, `emergency`, `recover`, `report`. Authenticated modes refuse without dated scope, frozen five-contract shortlist, verified fee/rate/dividend inputs, and matching per-session authorization. Even with a later authorization file, this head still blocks Webull login until independent activation review and explicit per-session approval.
- Dashboard real-source mode is explicit (`OPTIONSBETA_REAL_RUNTIME=1` / operator dashboard). Default `python -m optionsbeta.dashboard` remains fixture/offline. Missing vendor fields stay NOT_READY.
- Real collector remains default-deny: collection off, persistence off, G1 missing, session authorization missing.
- Workstream A storage controls already accepted (gap journal, entitlement checks, retention, tombstone fsync, OS exclusive root ownership) remain in force. This head adds actual session-authorization and exact dated-scope checks for the real path.

### Missing G1 evidence

No owner-supplied G1 evidence file was found in the repository, `.local/`, `data/`, or inspected local runtime paths. Committed `rights_evidence_path` remains empty. G1 is unsatisfied. Missing fields, not invented:

- owner-supplied outside-git evidence file path
- `scope`
- `products`
- `feeds`
- `source`
- `retention`
- `derived_use`
- `sinks` (`local_parquet` only)
- `effective_utc`
- `expires_utc` or `until_revoked`
- `review_by_utc`
- `revocation`
- `source_docs`
- `fail_closed`

Licensing was not reopened and Webull was not contacted.

### Readiness packet

`python -m optionsbeta.operator readiness` is **NO-GO**. Remaining blockers: unconfigured G1 evidence, unfrozen dated AAPL five-contract shortlist, missing verified fee/rate/dividend inputs, missing per-session authorization, independent activation review incomplete, authenticated read-only preflight unauthorized/unexecuted, and no explicit dated owner authorization for the first paper session. Dated AAPL monthly expiry remains 2026-12-18; G5 review is required if that scope expires or changes. Financial limits remain simulated `$100`, 5%/5% caps, one pending/open position, settled cash, long single-leg only, no overnight/leverage/short/forced trades.

### Author validation

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 535 passed, 13 skipped, 1 warning (ssl.PROTOCOL_TLS deprecation in tests/test_sdk.py)
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 546 passed, 2 skipped (live R2)
cd dashboard && npm test && npm run build
# 2 frontend tests passed; production bundle index-aSVwv-oQ.js 227.10 kB, gzip 70.84 kB
uv run --locked python scripts/scan.py
# index and reachable history scan passed
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator readiness
# NO-GO; missing G1 fields listed above
```

Defaults remain offline/mock; `dashboard.enabled=false`, paper/order/live submission off, collection/R2/real persistence off. No live orders. No authenticated collection. This record is not independent activation review.

## December 17, 2026 — Phase 8 HOLD 7811146145 correction submitted for re-review

**Owner instruction:** Follow the consolidated independent review and activation instructions in PR #23 comment 7811146145. Close the remaining fixture-engineering HOLD first. Do not merge PR #23, start a real-source activation PR against unaccepted `main`, authenticate Webull, persist real observations, or start a paper session without the sequenced independent ACCEPT and later owner authorizations.

### Phase 8 HOLD 7811146145 corrections

Independent scoped engineering HOLD on exact head `fea9bb43b43c5bc6967fd9cf2f15a974c6a3310d` / base `c3e67ede13b1a91a2ce55b6b8484ba842d60feee`: [PR #23 comment 7811146145](https://github.com/heyronith/options/pull/23#issuecomment-7811146145). This record is the author correction. It is not independent review. PR #23 is not merged. Phase 9 remains gated. Real-source activation remains a later separate PR against accepted `main`.

Production corrections, without changing ForecastWorker, PricingWorker CRR, `score_bound_research`, Phase 7 accounting/risk, or the 5%/5% caps:

- `_apply_owner_clock` no longer forwards a ready entry health after a failed clock-intent persist. A missing durable clock intent now applies an explicit entry veto before the OMS tick, still attempts independently validated SELL handling when the durable OMS path remains available, and does not write a clock acknowledgement for an uncommitted intent. Clock-acknowledgement persist failure halts new entries and continues risk with the entry veto.
- `_drain_frames` now fail-closes on any admission, submit, or acknowledgement exception, including ordinary `RuntimeError`/`OSError`. An admission without a completed effect is aborted with an indeterminate acknowledgement where durability remains available. The running owner remains alive for safety exits.
- CommandQueue classifies ordinary exceptions from durable prebind/effect evidence. A prebound or otherwise unproven mutation is `indeterminate` and immediately latches recovery. Plan-only `CommandFault` still raises without claiming a mutation. `_apply_command` also latches when a non-`CommandFault` exception escapes after prebind or effect evidence.
- Replay now compares the destination admission-effect record to the recorded effect in both submitted and non-submitted cases: decision identity and quantity, approval, order id/state, reasons, fee identity, destination order/fill identities, and source snapshot cash/settled/reserved when a complete snapshot exists. Copied source metadata is not reported as replay success. Incomplete or indeterminate admission chains remain unreplayable.

Offline activation inventory, not an activation claim:

- No owner-supplied G1 evidence file was found in the repository, `.local/`, `data/`, or the ignored local runtime paths inspected for this correction. Committed `rights_evidence_path` remains empty. G1 remains unsatisfied. Missing evidence fields are listed in the re-review request; they were not invented.
- Independent review 7811146145 sequences real-source adapter work, authenticated read-only validation, and the first paper session after Phase 8 scoped ACCEPT, authorized merge, evidence review, activation-PR review, and separate session approval. Those later steps were not started on this fixture PR.

Author validation on `phase-08-integrated-dashboard` before CI:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 518 passed, 13 skipped, 1 warning (ssl.PROTOCOL_TLS deprecation in tests/test_sdk.py)
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 529 passed, 2 skipped (live R2)
cd dashboard && npm test && npm run build
# 2 frontend tests passed; production bundle index-EwrS0lTx.js 227.04 kB, gzip 70.81 kB
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; `dashboard.enabled=false`, paper/order/live submission off, collection/R2/real persistence off, forecasting/pricing/strategy committed-disabled. Fixture runtime enables forecasting/pricing only in memory. No live orders. No authenticated collection.

## December 17, 2026 — Phase 8 HOLD 7809891776 correction submitted for re-review

**Owner instruction:** Resolve the three residual safety and recovery defects in independent review comment 7809891776. Concentrate exclusively on fail-closed execution, persistent recovery state and deterministic execution replay. Investigate the two CI timing failures. Preserve all accepted components and avoid unrelated refactoring or architectural expansion. Submit one consolidated correction with complete regression evidence.

### Phase 8 HOLD 7809891776 corrections

Independent consolidated engineering HOLD on exact head `03189f184e8644dc7c687c67b0a5507b4b458e6e` / base `c3e67ede13b1a91a2ce55b6b8484ba842d60feee`: [PR #23 comment 7809891776](https://github.com/heyronith/options/pull/23#issuecomment-7809891776). This record is the author correction. It is not independent review. PR #23 is not merged. Phase 9 remains gated.

Production corrections, without changing ForecastWorker, PricingWorker CRR, `score_bound_research`, Phase 7 accounting/risk, or the 5%/5% caps:

- Fault-continuation OMS ticks now pass explicit entry-not-ready health. A working BUY cannot fill from a cached post-arrival book while recovery, command, or model-entry state is unresolved. SELL fill eligibility remains independently quote/clock validated. Command mutation faults are classified from durable prebind/effect evidence: an unproven mutation returns `indeterminate` and halts new entries while the owner remains running. A proven effect with a missing receipt also halts immediately.
- Startup restores persistent halt, indeterminate command receipts, unacknowledged quotes, frames without admission, admissions without a completed execution acknowledgement, and clocks without a committed acknowledgement. Recovery is not auto-cleared by a newer quote. Safety exits remain available. Rejected frames after restart complete their futures even when no prior contract is bound.
- Clock events persist the paired UTC/monotonic sample before the OMS transition and record a committed acknowledgement afterwards. Admission persists intent before submit and an outcome acknowledgement after the Phase 7 result. Replay requires those acknowledgements, honors recorded command status, rejects incomplete traces, and compares decisions, submitted orders, fills, cash, settled cash, reserved cash, and fee identity.

CI timing investigation, not labeled unrelated:

- PR job 154387203318 failed `test_baselines_are_aligned_mark_errors_not_fabricated_pnl` with `TimeoutError: production capture drain timed out` on the labeled second `run_research_cycle`. Local unlabeled/labeled cycles drained in about 0.05–0.08 s. Injecting a 2.2 s publish delay reproduced the same timeout at the previous 2.0 s bound. Drain now uses the existing shutdown drain budget, reports accepted/published/pending counts, and capture close runs even if drain fails. A regression delays publish 2.2 s and requires drain success.
- PR job 154389394421 failed `test_b3_sustained_synthetic_publish_under_budgets` with `assert 0 > 0` and `enqueued=106, dropped=0`. The 0.02 s worker sleep is a timing race: the producer can finish 24 publishes without overflowing a queue of 64 if the worker keeps up. Isolated local repeats reproduced the same dropped=0 failure. The test now holds the analytics worker until the pressure publishes complete, then asserts drops. Fifteen isolated repeats passed after that hold.

Author validation on `phase-08-integrated-dashboard` before CI:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 512 passed, 13 skipped, 1 warning (ssl.PROTOCOL_TLS deprecation in tests/test_sdk.py)
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 523 passed, 2 skipped (live R2)
cd dashboard && npm test && npm run build
# 2 frontend tests passed; production bundle index-EwrS0lTx.js 227.04 kB, gzip 70.81 kB
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; `dashboard.enabled=false`, paper/order/live submission off, collection/R2/real persistence off, forecasting/pricing/strategy committed-disabled. Fixture runtime enables forecasting/pricing only in memory. No live orders. No authenticated collection. Scan and CI for the corrected head are recorded with the Phase 8 pull request after they complete.

## December 17, 2026 — Phase 8 HOLD 7808807227 correction submitted for re-review

**Owner instruction:** Address the consolidated independent review in comment 7808807227. Do not implement isolated symptom-level patches. Resolve the underlying state-management, event-ordering, durability and concurrency invariants across the affected components. Before resubmission, conduct a comprehensive regression and fault-injection review covering every finding, including their interactions. Freeze new features. Preserve accepted forecasting, pricing, strategy, accounting and risk components. Submit one consolidated correction with complete validation evidence. No unrelated architectural expansion or unauthorized activation.

### Phase 8 HOLD 7808807227 corrections

Independent consolidated engineering HOLD on exact head `70a83d9226a360de8cef228456e9c51c5f3f9540` / base `c3e67ede13b1a91a2ce55b6b8484ba842d60feee`: [PR #23 comment 7808807227](https://github.com/heyronith/options/pull/23#issuecomment-7808807227). This record is the author correction. It is not independent review. PR #23 is not merged. Phase 9 remains gated.

Production corrections, without changing ForecastWorker, PricingWorker CRR, `score_bound_research`, Phase 7 accounting/risk, or the 5%/5% caps:

- Quote admission returns `accepted`, `identical_duplicate`, or `rejected` with an immutable content digest and assigned generation. Identity includes underlying, IV, books, fees, and policy. Rejected older or conflicting observations stay rejected on retry and never take the current generation. Only an accepted current generation is computed; duplicates reuse the admitted ref/generation. Entry health is bound to the current publication generation. Superseded publications are invalidated for entry; market-only SELL checks remain independent. Computed candidate and effective veto are recorded separately. Same-UTC owner clock/book transitions use unique event-sequenced OMS keys, and marks occur before exit/risk evaluation.
- Command recovery fail-closes as `indeterminate` when a Phase 7 mutation may have committed without a durable command binding. The window between mutation and binding is injected and restarted. Incomplete intents halt new entries until explicit reconciliation. Plan-only retries record a new attempt and current clock; they do not infer success from an unrelated control at the old plan timestamp. Reconcile validates the committed event kind, payload, stop reason, config fields including profit target, and bound clock. Durability failure after mutation does not persist a false rejected receipt. Existing start does not claim applied for a later start command.
- Capture sequence, generation, and event sequence restore on reopen. Admission uses the compute item's frame ref and persists the final decision before execution. Replay waits on recorded quote-applied acknowledgements and generation, follows recorded clock/overflow order, rejects missing acks, tampered refs, and fee-version mismatch, and compares effective decisions, fills, orders, and balances. Sidecar writes preserve the free-space reserve plus projected bytes. Capture/queue faults halt new entries; independent risk/stop continues where the durable OMS path remains available, otherwise recovery is required. Shutdown resolves pending futures and requires writer termination.
- Dashboard publish is coalesced and bounded at the thread boundary. Hook errors are contained. Lifespan detaches the hook and unbinds the loop. Subscriber count is limited. HTTP readiness uses monotonic owner heartbeat age and does not treat an HTTP-generated stamp as engine liveness. The UI ignores snapshot-version regressions unless the owner epoch changes, reconnects, resyncs, and retains the same command ID on ambiguous timeout.

Author validation on `phase-08-integrated-dashboard` before CI:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 506 passed, 13 skipped, 1 warning (ssl.PROTOCOL_TLS deprecation in tests/test_sdk.py)
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 517 passed, 2 skipped (live R2)
cd dashboard && npm test && npm run build
# 2 frontend tests passed; production bundle index-EwrS0lTx.js 227.04 kB, gzip 70.81 kB
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; `dashboard.enabled=false`, paper/order/live submission off, collection/R2/real persistence off, forecasting/pricing/strategy committed-disabled. Fixture runtime enables forecasting/pricing only in memory. No live orders. No authenticated collection. Scan and CI for the corrected head are recorded with the Phase 8 pull request after they complete.

## December 17, 2026 — Phase 8 HOLD 7799831830 correction submitted for re-review

**Owner instruction:** Resolve the three residual HOLD defects documented in review comment 7799831830. Preserve the existing architecture and accepted implementations. Focus on deterministic event ordering, generation-bound forecasts, exact command recovery and crash-safe replay. Regression tests must demonstrate the identified failure scenarios, not merely successful normal execution. Submit the corrected exact head with completed CI evidence. Do not merge without authorization.

### Phase 8 HOLD 7799831830 corrections

Independent targeted engineering HOLD on exact head `d678f7d934cc6d6b49e8e7e145ae5e79e1bd0a04` / base `c3e67ede13b1a91a2ce55b6b8484ba842d60feee`: [PR #23 comment 7799831830](https://github.com/heyronith/options/pull/23#issuecomment-7799831830). This record is the author correction. It is not independent review. PR #23 is not merged. Phase 9 remains gated.

Production corrections, without changing ForecastWorker, PricingWorker CRR, `score_bound_research`, Phase 7 OMS, or the 5%/5% caps:

- Compute backlog items keep the generation assigned at admission. A later admitted frame cannot make an older backlog frame look current. Stale backlog is discarded before compute or before decision. Per-pump quote and frame drains are bounded, with emergency stop and clock ticks first. Overflow invalidates entry until a newer admitted generation.
- Command execution samples health from the same current paired clock. A plan-only crash does not replay a stale plan timestamp. Recovery returns applied only when this command's durable effect binding names the exact Phase 7 event key and committed payload. Unproven start/stop/config effects fail closed. Profit-target-only differences are compared.
- Quote and frame sidecars are content-hashed, atomically written with fsync, and bounded by storage budgets. The durable quote ref is persisted before book/OMS effects. Reopen verifies the full-frame hash and fee/policy identity. Replay holds publication until the recorded admit event so intervening quote/clock/emergency events keep recorded order. The weighted delayed path must exercise a candidate, liquidate while inference is busy, and match replay fills, orders, decisions, and balances.

Author validation on `phase-08-integrated-dashboard` before CI:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 491 passed, 13 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 502 passed, 2 skipped (live R2)
cd dashboard && npm test && npm run build
# 2 frontend tests passed; production bundle index-Bdn4wLZl.js 226.41 kB, gzip 70.57 kB
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; `dashboard.enabled=false`, paper/order/live submission off, collection/R2/real persistence off, forecasting/pricing/strategy committed-disabled. Fixture runtime enables forecasting/pricing only in memory. No live orders. No authenticated collection. Scan and CI for the corrected head are recorded with the Phase 8 pull request after they complete.

## December 17, 2026 — Phase 8 HOLD 7798024478 correction submitted for re-review

**Owner instruction:** Resolve the three targeted HOLD findings in independent review comment 7798024478. Ensure newer market observations cannot be overwritten by older inference results, queue saturation cannot block safety operations, and recovered commands are tied to their exact durable effects. Demonstrate independent replay from recorded events and successful liquidation of an existing position while inference remains busy. Preserve all accepted components. No architectural expansion or unrelated refactoring. Submit the corrected exact head with completed CI evidence. Do not merge without authorization.

### Phase 8 HOLD 7798024478 corrections

Independent targeted engineering HOLD on exact head `be7fe4f9535f5560043eeaac4791b5164200df97` / base `c3e67ede13b1a91a2ce55b6b8484ba842d60feee`: [PR #23 comment 7798024478](https://github.com/heyronith/options/pull/23#issuecomment-7798024478). This record is the author correction. It is not independent review. PR #23 is not merged. Phase 9 remains gated.

Production corrections, without changing ForecastWorker, PricingWorker CRR, `score_bound_research`, Phase 7 OMS, or the 5%/5% caps:

- Quote admission is a bounded nonblocking queue, separate from the compute backlog. Each admitted quote is applied once. Overflow increments a gap counter and never blocks the owner. A later quote never regresses the latest book. Inference results are generation-bound to the admitted state at start; a superseded result is not auto-submitted and does not replace the newer book. Final admission resamples the paired clock after scoring. The owner remains the single OMS writer.
- Concurrent compute saturation fail-closes with nonblocking overflow. Emergency stop continues on the reserved channel. The weighted delayed-worker test opens a position, saturates the compute queue, admits a newer changed quote within 2 s, applies emergency stop, and liquidates while inference remains inflight. Default CI still cannot open a weighted position; that liquidation demonstration stays in the separately reported weighted suite.
- Dashboard commands bind durable identity and digest to the exact Phase 7 effect. Inflight admission is synchronized and payload-checked. Cache misses reload the durable receipt. Reconciliation uses this command's plan clock and matching Phase 7 event payload, never an unrelated latch or config version. Tests cover A/B conflicting recovery, concurrent same-id conflicting payload, timeout/retry, and result-cache eviction.
- Durable sidecar frames are written before decision effects, together with ordered quote, clock, and command events plus policy/cost identities. Independent replay reopens the recorded sqlite journal and sidecar files and reconstructs the dest session. Default CI reconstructs the abstention trace. The weighted suite reconstructs the entry/exit fill and cash trace from the recorded delayed-worker liquidation session.

Author validation on `phase-08-integrated-dashboard` before CI:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 485 passed, 13 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 496 passed, 2 skipped (live R2)
cd dashboard && npm test && npm run build
# 2 frontend tests passed; production bundle index-Bdn4wLZl.js 226.41 kB, gzip 70.57 kB
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; `dashboard.enabled=false`, paper/order/live submission off, collection/R2/real persistence off, forecasting/pricing/strategy committed-disabled. Fixture runtime enables forecasting/pricing only in memory. No live orders. No authenticated collection. Scan and CI for the corrected head are recorded with the Phase 8 pull request after they complete.

## December 17, 2026 — Phase 8 HOLD 7797720572 correction submitted for re-review

**Owner instruction:** Resolve the targeted Phase 8 HOLD findings in independent review comment 7797720572. Prioritize nonblocking forecasting, independent safety exits, current-clock trade admission, durable dashboard commands and accurate system health measurements. Preserve the integrated production components, existing financial limits and resource constraints. Demonstrate slow-inference safety, automatic execution, dashboard failure isolation and exact replay consistency. No architectural expansion, unauthorized collection or live orders. Submit corrected engineering with completed CI evidence. Do not merge without authorization.

### Phase 8 HOLD 7797720572 corrections

Independent targeted engineering HOLD on exact head `b87a92bd619621b46b73d06667dab2f2fd7295e1` / base `c3e67ede13b1a91a2ce55b6b8484ba842d60feee`: [PR #23 comment 7797720572](https://github.com/heyronith/options/pull/23#issuecomment-7797720572). This record is the author correction. It is not independent review. PR #23 is not merged. Phase 9 remains gated.

Production corrections, without changing ForecastWorker, PricingWorker CRR, `score_bound_research`, Phase 7 OMS, or the 5%/5% caps:

- Forecast and CRR pricing run on a bounded off-owner worker with immutable frame inputs. The owner remains the single OMS writer. During inference the owner continues clock ticks, quote updates, and emergency/normal commands. Admission resamples the current paired clock, recomputes observational freshness, and scores with that clock. Stale publications and requests older than 2 s are dropped. ReplayClock identity is preserved for exact fixture replay; advancing clocks expose wall delay.
- BUY fill/admission requires current market health plus current model publication health. SELL fills continue to use independently validated market/clock quotes. `publish_health` derives `clock_ok` from domain and 150 ms lead checks rather than asserting true. Unknown model publication time fail-closes entry health.
- Commands derive health from the same paired clock sample. An injectable clock that advances on every sample can start trading after a valid fixture frame. Emergency stop uses a reserved bounded priority queue. Command wait is bounded; timeout does not invent an applied result; retry of the same `command_id` and payload returns the in-flight or durable result. Command identity is persisted before the Phase 7 effect. Incomplete intents reconcile from durable started/stop/config state and do not report a false applied result. Faults after identity persist and after effect before receipt are tested.
- Snapshot publication times and ages come from actual forecast/pricing publication stamps. Heartbeats do not reset model age. Readiness uses current health, stop latches, unknown/risk/profit vetoes, and fixture-versus-vendor required fields. Halted paper routing is `NOT_READY`. Remaining budget is remaining affordable capacity across trade cap, daily cap, allocation, settled cash, and cash.
- Owner storage uses configured production `StorageBudgets`, including the 1 GiB free-space reserve. Isolated fixture tests may inject a smaller reserve explicitly. Exact same-fixture replay identity is tested. Real monotonic pipeline measurement and concurrent dashboard load/slow-client isolation record queue, drop, and writer stats. `python -m optionsbeta.dashboard` still defaults to no models and no frames. `OPTIONSBETA_FIXTURE_RUNTIME=1` selects labeled fixture-only integrated mode with paper submission still off.

Author validation on `phase-08-integrated-dashboard` before CI:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 481 passed, 13 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 492 passed, 2 skipped (live R2)
cd dashboard && npm test && npm run build
# 2 frontend tests passed; production bundle index-Bdn4wLZl.js 226.41 kB, gzip 70.57 kB
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; `dashboard.enabled=false`, paper/order/live submission off, collection/R2/real persistence off, forecasting/pricing/strategy committed-disabled. Fixture runtime enables forecasting/pricing only in memory. No live orders. No authenticated collection. Scan and CI for the corrected head are recorded with the Phase 8 pull request after they complete.

## December 17, 2026 — Phase 8 HOLD 7797062508 correction submitted for re-review

**Owner instruction:** Address the four Phase 8 engineering blockers documented in independent review comment 7797062508. Prioritize continuous automated trading loop using accepted production components; authoritative synchronized dashboard command execution; continuous WebSocket updates, stale-data detection and recovery; actual backend-driven health monitoring and full-pipeline latency measurement. Demonstrate end-to-end operation using permitted fixtures, including automated entries, exits, risk vetoes, restart recovery and dashboard failure isolation. Do not substitute precomputed forecasts or standalone test helpers for integrated production components. Preserve all existing financial risk limits and activation gates. Submit corrected engineering with completed CI evidence.

### Phase 8 HOLD 7797062508 corrections

Independent engineering HOLD on exact head `9b60484358bf501b5fb0b73ed28ba1d9744763f6` / base `c3e67ede13b1a91a2ce55b6b8484ba842d60feee`: [PR #23 comment 7797062508](https://github.com/heyronith/options/pull/23#issuecomment-7797062508). This record is the author correction. It is not independent review. PR #23 is not merged. Phase 9 remains gated.

Production corrections:

- `FixtureRuntimeOwner` is the timestamped event owner. Admitted labeled synthetic AAPL frames run `ForecastWorker` → `PricingWorker` CRR → `score_bound_research` → Phase 7 OMS. Caller-supplied gates/marks are rejected. Nonsynthetic frames fail closed before journal mutation. An independent clock timer drives fills, exits, and heartbeats. Default CI without model weights still executes the production forecast/pricing path and records honest abstention when Kronos/Chronos publications are absent. Weighted local evidence with `OPTIONSBETA_FORECAST_WEIGHTS=1` produced a `research_paper_v1` candidate from actual Kronos/Chronos/CRR publications, auto-submitted quantity 1 at ask `$0.04`, filled to cash `$95.99`, then closed at bid `$0.03` to cash `$98.98` and quantity 0.
- Dashboard commands enqueue onto the owner thread. HTTP waits for applied/rejected acknowledgment. Commands use the owner's current paired clock and health. Duplicate `command_id` values reuse a result only when the payload digest matches; conflicting reuse fail-closes. `expected_config_version` is required for session config and is not applied to emergency stop. Stale start is rejected. Emergency commands have priority. SQLite remains owner-thread only.
- Snapshots are immutable, versioned, and published from the owner on engine events and heartbeats, not only after HTTP commands. The hub coalesces slow subscribers and records gaps. WebSocket authentication uses the first message, not a query token. Snapshot and other reads require the local bearer token. The UI treats missing or aged receipts as stale `NOT_READY`, resyncs REST on version gaps, and does not mark connected merely because the socket opened.
- Health is measured from current books, candle counts, model publication counts, clock uncertainty, writer/queue/drop stats, and process RSS. Invalid books are unavailable. Underlying, gates, and books are replaced per observation rather than retained and relabeled. Remaining trade budget uses `remaining_trade_budget()`. Readiness distinguishes fixture, engine, paper routing, and dashboard connection; paper-disabled routing cannot display overall `READY`.
- Risk vetoes, restart recovery, command conflict/stale/emergency, slow/disconnected dashboard isolation, and pipeline latency stages are covered with permitted fixtures. Optional stop-loss/take-profit/trailing policies were not added. Phase 9 metrics remain null.

Author validation on `phase-08-integrated-dashboard` before CI:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 470 passed, 12 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 480 passed, 2 skipped (live R2)
cd dashboard && npm test && npm run build
# 2 frontend tests passed; production bundle index-Bdn4wLZl.js 226.41 kB, gzip 70.57 kB
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; `dashboard.enabled=false`, paper/order/live submission off, collection/R2/real persistence off, forecasting/pricing/strategy committed-disabled. Fixture runtime enables forecasting/pricing only in memory. No live orders. No authenticated collection. Scan and CI for the corrected head are recorded with the Phase 8 pull request after they complete.

## December 16, 2026 — Phase 8 integrated loop and dashboard submitted for independent review

**Owner instruction:** Phase 7 engineering is independently ACCEPTED at exact head `e95f98a9b7be973316e5327566e5ba03190c27d5`. Merge PR #21 and verify the resulting main branch. Immediately begin Phase 8 production implementation according to the accepted paper-trading and dashboard plans, including binding requirements in independent acceptance comment 7796516976. Implement the integrated trading loop, React/TypeScript dashboard, FastAPI interface, REST/WebSocket communication, session controls, detailed Webull data health monitoring, positions, orders, P&L and system diagnostics. Prioritize end-to-end integration, operational reliability, backend-authoritative controls, latency and resource efficiency. Submit completed Phase 8 engineering for independent review. Preserve all existing risk limits and real-data activation gates. No live orders or unauthorized persistence.

### Phase 7 merge

Independent scoped engineering ACCEPT: [PR #21 comment 7796516976](https://github.com/heyronith/options/pull/21#issuecomment-7796516976) on exact head `e95f98a9b7be973316e5327566e5ba03190c27d5` / base `f86fd440608a1b282fc2f6f5511cef386f7a5988`. Owner-authorized merge used `--match-head-commit e95f98a9b7be973316e5327566e5ba03190c27d5`. Resulting `main` is merge commit `c3e67ede13b1a91a2ce55b6b8484ba842d60feee`. The accepted head is an ancestor of that main. Phase 8 engineering then started on `phase-08-integrated-dashboard`. This record is not independent Phase 8 review.

### Phase 8 engineering

Binding Phase 8 obligations from ACCEPT 7796516976 and dashboard ACCEPT 7794727792 were implemented without reopening accepted Phase 7 accounting, without changing frozen `research_paper_v1` / `conservative_limit_v1`, and without weakening 5%/5% caps, settled-cash, single-position, long-call/put, or no-overnight limits.

- `PaperLoop` drives the same research policy and Phase 7 runtime. Missing forecast, pricing, contract, or book inputs abstain. Shadow records intents and submits no orders. Forecast reversal remains unavailable until a later complete publication.
- Fixture E2E uses policy-sized quantity 2 at ask `$0.02`: after two `$0.02` fills cash is `$95.98`. A later close of quantity 2 at bid `$0.03` leaves cash `$101.96` and realized P&L `$1.96`. Duplicate books do not consume liquidity twice. Partial fill, timeout, restart, session-end unresolved exposure, and model-health-false safety liquidation are exercised through the loop.
- Health matrix reports Webull authentication/entitlement as unknown/unavailable while collection is off; underlying BBO is not substituted from option quotes; optional Greeks stay optional; local rate/dividend/fee assumptions stay distinct from vendor feeds; quote-change age is diagnostic only; HTTP recency remains request-start; observational freshness 2 s and skew 1 s stay candidate policy.
- FastAPI is loopback-only. Mutations require local bearer token, Origin, Host, and CSRF. WebSocket requires token and Origin. No CORS middleware. Commands are idempotent, revision-checked, bounded, and acknowledged applied or rejected. Trading start is rejected when the backend does not actually start. Dashboard disconnect shows `NOT_READY` and does not halt the engine. UI never writes SQLite or receives broker credentials.
- React/TypeScript dashboard is a static local bundle with no CDN or telemetry. Session dollars and backend percentages are displayed. Remaining trade budget is backend-computed. Phase 9 baseline stays null.
- Committed defaults remain `dashboard.enabled=false`, loopback bind, paper/order/live submission off, collection off, real persistence off, R2 off. Local dashboard start is operator-initiated and still shadow/paper-disabled.

Pinned dashboard stack, observed locally on Darwin ARM64:

- Python extra `dashboard`: FastAPI 0.168.1 MIT, Starlette 1.10.0 BSD-3-Clause, Uvicorn 0.58.0 BSD-3-Clause, websockets 17.4 BSD-3-Clause, httpx 0.28.1 BSD-3-Clause
- Frontend lockfile: React 19.3.1 MIT, react-dom 19.3.1 MIT, TypeScript 7.0.2 Apache-2.0, Vite 8.4.4 MIT, `@vitejs/plugin-react` 6.3.1 MIT, vitest 5.1.2 MIT; Node 22.23.4; npm 10.9.9
- Production bundle: `index-BvSfZz2C.js` 225.30 kB, gzip 70.26 kB; CSS `index-BCrjmZGu.css`; no CDN/telemetry strings in `dashboard/dist`
- Measured local REST snapshot p50 0.961 ms / p95 1.368 ms over 20 loopback requests; static JS fetch 2.966 ms. These are author measurements, not independent review.

Author validation on `phase-08-integrated-dashboard`:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 471 passed, 11 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard pytest -q
# 480 passed, 2 skipped (live R2)
cd dashboard && npm test && npm run build
# 1 frontend test passed; production build succeeded
```

Local browser verification on `http://127.0.0.1:8787`: health bar, capital/risk dollars and percents, unknown entitlement, unavailable vendor quotes, baseline unavailable, WebSocket connect after local token, and Start remaining fail-closed while market health is not ready. Scan and CI for the submitted head are recorded with the Phase 8 pull request after they complete.

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence/dashboard auto-start off. No live orders. No authenticated collection. Phase 9 remains gated.

## December 16, 2026 — Phase 7 remaining HOLD 7796138407

**Owner instruction:** Resolve the single remaining HOLD in review comment 7796138407. Separate BUY and SELL fill eligibility. Safety exits and position risk marking must remain operational during forecasting model failures, provided market-data and clock validation pass. Extend the existing regression test to demonstrate completed liquidation and exact financial accounting while model health remains false. Preserve all other accepted corrections. No unrelated changes or architectural expansion.

### Phase 7 HOLD 7796138407 corrections

Independent targeted re-review HOLD on exact head `6697908e54ed6e0851f50d3090080f55a56f968f` / base `f86fd440608a1b282fc2f6f5511cef386f7a5988`: [PR #21 comment 7796138407](https://github.com/heyronith/options/pull/21#issuecomment-7796138407). This record is the author correction. It is not independent review. PR #21 is not merged. Phase 8 implementation remains gated.

Production corrections, limited to the remaining HOLD finding:

- BUY fill eligibility still requires the full entry health gate, including paired current `HealthSample.ready`. SELL fill eligibility uses independently validated market and clock checks: actual valid book, matching identity, session, causality, freshness, skew, and eligible deadline. Model or health unreadiness cannot block a SELL fill when those market-data checks pass.
- Position risk marking uses the same market and clock eligibility as safety exits. Forecasting model failure no longer suppresses executable-bid marking when the book and clock are valid.
- `test_safety_exit_submits_when_model_health_is_not_ready` now proves a BUY cannot fill while model health is false, then that a later safety liquidation completes while model health remains false. After a `$0.02` buy and a deadline SELL at bid `$0.03`, an invalid post-arrival crossed quote leaves the sell unfilled. The subsequent eligible quote fills the close and leaves cash `$100.98`, settled cash `$97.99`, realized P&L `$0.98`, reserved `$0`, open premium `$0`, and quantity 0.

Accepted reconciliation evidence, consumed-liquidity rejection, same-clock mark-before-exit, invalid-book unresolved handling, cost-basis round trips, and writer lifecycle guards were preserved. Kronos, Chronos-2, CRR, `research_paper_v1`, and architecture were not reopened. Collection, real persistence, R2, live orders, and Phase 8 engineering remain off. Committed `paper_submission_enabled` remains false.

Author validation on `phase-07-paper-oms` after HOLD 7796138407 correction:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 450 passed, 11 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 459 passed, 2 skipped (live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off. Scan and CI for the corrected head are recorded with the Phase 7 pull request after they complete.

## December 16, 2026 — Phase 7 remaining HOLD 7795590369 submitted for re-review

**Owner instruction:** Resolve the two remaining targeted HOLD findings in independent review comment 7795590369. Enforce authoritative reconciliation evidence, prevent repeated liquidity consumption, and correct the sequence of mark-to-market calculations and independent risk exits. Preserve all accepted accounting corrections and regression coverage. No architectural expansion or unrelated refactoring. Submit the corrected exact head with completed CI evidence.

### Phase 7 HOLD 7795590369 corrections

Independent targeted re-review HOLD on exact head `af18f49bf9351a084155b59dc242a6e1d225f5b8` / base `f86fd440608a1b282fc2f6f5511cef386f7a5988`: [PR #21 comment 7795590369](https://github.com/heyronith/options/pull/21#issuecomment-7795590369). This record is the author correction. It is not independent review. PR #21 is not merged. Phase 8 implementation remains gated.

Production corrections, limited to the remaining HOLD findings:

- Unknown reconciliation may apply a new fill only when that fill identity matches a committed `phase7_fill` journal event for the same order, quantity, price, notional, timestamp, and liquidity identity. Well-formed caller tuples that were never committed are rejected and do not append. Remaining displayed size is checked against already-consumed size for that source identity and side, so a reused size-one fill identity cannot be consumed again. Residual cancel reconciliation requires durable timeout, cancel-pending, or canceled evidence. Without additional committed fill evidence, reconciliation keeps the known partial quantity. After one fill of a two-contract UNKNOWN buy, remaining-quantity reconcile leaves cash `$97.99`, premium `$2.00`, reserved `$2.03`, and quantity 1 in both live memory and restart recovery. Cancel of that residual, after durable cancel-pending evidence, leaves cash `$97.99`, reserved `$0.01`, and quantity 1 across restart.
- `_on_clock` applies working-order fills, then a validated mark, then independent risk and exit evaluation. A `$0.02` buy marked near the entry bid keeps daily loss `$0.02`. After the daily cap is tightened to `$1.00` within settled-cash and incurred-loss constraints, the next clock mark at bid `$0.01` records unrealized `-$1.02` and daily loss `$1.02` and submits the risk exit on that same clock event. Deadline exits with crossed, wrong-domain, or zero-size quotes record unresolved exposure and halt without creating a sell order. Safety-exit quote eligibility uses causal clock, domain, freshness, size, and uncrossed book checks and does not wait on model or health readiness. Missing or invalid bids still record unresolved and never invent a liquidation order.

Accepted cost-basis round trips, cumulative partial accounting, closed-lot generation, causal quote gates, and writer lifecycle guards were preserved. Kronos, Chronos-2, CRR, `research_paper_v1`, and architecture were not reopened. Collection, real persistence, R2, live orders, and Phase 8 engineering remain off. Committed `paper_submission_enabled` remains false.

Author validation on `phase-07-paper-oms` after HOLD 7795590369 correction:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 450 passed, 11 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 459 passed, 2 skipped (live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off. Scan and CI for the corrected head are recorded with the Phase 7 pull request after they complete.

## December 16, 2026 — Phase 7 remaining HOLD 7795328315 submitted for re-review

**Owner instruction:** Address the remaining targeted HOLD findings in independent review comment 7795328315. Focus exclusively on reconciliation accounting, repeated-position lifecycle, authoritative quote validation and writer lifecycle safety. Demonstrate identical financial balances and position quantities during normal execution, reconciliation and restart recovery. Preserve the corrected cost-basis accounting and existing regression coverage. Do not introduce new architecture or reopen accepted components. Submit the corrected exact head with completed CI evidence. Phase 8 remains gated.

### Phase 7 HOLD 7795328315 corrections

Independent targeted re-review HOLD on exact head `8101155bb661cc4930bbcddc4d82a05a64b6281c` / base `f86fd440608a1b282fc2f6f5511cef386f7a5988`: [PR #21 comment 7795328315](https://github.com/heyronith/options/pull/21#issuecomment-7795328315). This record is the author correction. It is not independent review. PR #21 is not merged. Phase 8 implementation remains gated.

Production corrections, limited to the remaining HOLD findings:

- Unknown reconciliation now validates existing plus new plus remaining quantity against the original order, globally unique fill IDs, original fill timestamps, deadline eligibility, and simulator liquidity-identity proof before any journal append. Invalid evidence does not append. Live reconciliation applies the same capital and position effects as replay, including BUY cash/position and SELL cash, basis, and realized P&L. Canceled partial residuals become terminal canceled with remaining quantity zero. A two-contract UNKNOWN after one fill that later reconciles a second proven fill leaves cash `$95.98`, premium `$4.00`, reserved `$0.02`, and quantity 2 in both live memory and restart recovery. Canceling the residual after one fill leaves cash `$97.99`, reserved `$0.01`, and quantity 1 in both live memory and restart recovery.
- A closed same-contract position starts a new lot on the next buy. Independent exits use the first fill of the active lot. Entry metadata is journaled before submission. Duplicate order IDs retry only when the candidate identity matches; a conflicting candidate is rejected.
- Marks, fills, and final entry quotes reuse the causal book validator plus paired current health, clock domain, freshness, skew, stream lag, and positive size. `_on_clock` applies fills before marking. Stale or ineligible quotes cannot fill. A `$0.02` buy marked at bid `$0.01` leaves unrealized P&L `-$1.02` on the same clock event.
- `close()` marks the runtime closed and releases store ownership. Later mutations on the closed instance fail. Writer guards cover recover, reconcile, entry, book, clock, exits, and control commands. Any exception after a durable journal commit poisons the runtime.

Kronos, Chronos-2, CRR, `research_paper_v1`, cost-basis close accounting, and architecture were not reopened. Collection, real persistence, R2, live orders, and Phase 8 engineering remain off. Committed `paper_submission_enabled` remains false.

Author validation on `phase-07-paper-oms` after HOLD 7795328315 correction:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 446 passed, 11 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 455 passed, 2 skipped (live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off. Scan and CI for the corrected head are recorded with the Phase 7 pull request after they complete.

## December 16, 2026 — Phase 7 remaining HOLD 7794984411 submitted for re-review

**Owner instruction:** Resolve the remaining Phase 7 blockers documented in independent review comment 7794984411. Prioritize exact numerical capital accounting, profitable and unprofitable round-trip trades, partial-fill recovery, authoritative risk admission and multi-day settlement consistency. Demonstrate complete transaction lifecycle tests with identical financial balances before and after restart. Do not expand architectural scope or reopen accepted components. Submit the corrected exact head with completed CI evidence. Phase 8 remains gated on Phase 7 engineering ACCEPT.

### Phase 7 HOLD 7794984411 corrections

Independent targeted engineering HOLD on exact head `e651c0d130262951cbcd0d8c4e524c28341bb008` / base `f86fd440608a1b282fc2f6f5511cef386f7a5988`: [PR #21 comment 7794984411](https://github.com/heyronith/options/pull/21#issuecomment-7794984411). This record is the author correction. It is not independent review. PR #21 is not merged. Phase 8 implementation remains gated.

Production corrections, limited to the remaining HOLD findings and accepted Phase 6 fill/exit components:

- Close accounting releases the exact BUY cost basis, including partial closes. Opening fees remain in unrealized and daily risk. Reservations stay bound to the entry lot. Profit, loss, and flat round trips conserve exact cash, settled cash, reserved close-fee remainder, open premium, and realized P&L. Closed positions mark unrealized P&L to zero so restart replay cannot leave a residual mark.
- Recovery restores `LiquidityLedger` consumed size and intent remaining/terminal identities. Fill quantity is rejected before the durable event if it exceeds remaining. Unknown reconciliation requires unique fill IDs, matching contract, quantity/remaining, notional, chronology after arrival, limit, and causal liquidity identity. `UNKNOWN` cannot fill. `CANCEL_PENDING` partial fills stay pending. Settlement application, initial day baseline, and mark state are journaled. Recovered open quantity without a current mark halts.
- Entry admission requires a validated `research_paper_v1` candidate, dated contract, fee version, paired current health, session day, start latch, and contemporaneous uncrossed book. Future books, stale health, and candidate quantity above the sizer cap are rejected. Committed runtime still stays out of `TRADING` and admits after the start latch from `READY`. Noncommitted runtime admits only from `TRADING`. Marks apply only to the matching instrument. Independent exits use the candidate horizon and session decision end. Later forecast exits remain unavailable without a later complete publication. Stale or invalid exits and residual sell timeouts record unresolved exposure and halt.
- One live paper runtime owns each operational store path. Runtime commands share the writer lock. A journal commit followed by an in-memory apply failure poisons the runtime. Out-of-day entry is rejected until reconciled rollover. Open, pending, or unresolved exposure cannot reset daily risk. Multi-day T+1 settled sale balances survive restart without injected realized P&L.

Executable lifecycle coverage is in `tests/test_hold_pr21_lifecycle.py`. Synthetic fees are `synthetic-fee-v1` with `$0.01` open and `$0.01` close. Bound quantity 1 at `$0.02` reserves `$2.02`. After the buy fill, cash and settled cash are `$97.99`, reserved close-fee remainder `$0.01`, and open premium `$2.00`. A `$0.03` sale leaves cash `$100.98`, settled cash `$97.99` until T+1, realized `$0.98`, and the same balances after restart. T+1 settlement then sets settled cash to `$100.98` and survives a second restart. A `$0.03` buy and `$0.01` sale leave cash `$97.98` and realized `-$2.02`. A flat `$0.02` round trip leaves cash `$99.98` and realized `-$0.02`. A two-contract buy at `$0.02` and one-contract `$0.03` close leave cash `$98.97`, premium `$2.00`, reserved `$0.01`, realized `$0.98`, and quantity 1; restart cannot refill more than the residual sell quantity.

Kronos, Chronos-2, CRR, `research_paper_v1`, and architecture were not reopened. Collection, real persistence, R2, live orders, and Phase 8 engineering remain off. Committed `paper_submission_enabled` remains false.

Author validation on `phase-07-paper-oms` after HOLD 7794984411 correction:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 440 passed, 11 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 449 passed, 2 skipped (live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off. Scan and CI for the corrected head are recorded with the Phase 7 pull request after they complete.

## December 16, 2026 — Phase 8 plan ACCEPT merged; Phase 7 HOLD 7794727064 submitted for re-review

**Owner instruction:** Phase 8 dashboard plan is independently ACCEPTED at exact head `6566372db32748026dde002b5f8cfa85144d325a`. Merge PR #22 under existing authorization, preserving all binding review requirements. Phase 7 engineering remains on HOLD. Address all four production-critical blockers documented in PR #21 review comment 7794727064. Prioritize transactional capital and order accounting, crash recovery, actual position closing, emergency controls, authoritative risk validation and multi-day session accounting. Reuse accepted Phase 6 components. Do not expand architectural scope. Submit corrected Phase 7 engineering for independent review with completed CI evidence. Phase 8 implementation remains gated on Phase 7 engineering ACCEPT. All real-data activation and live-order restrictions remain binding.

### Phase 8 plan merge

- Independent plan ACCEPT: [PR #22 comment 7794727792](https://github.com/heyronith/options/pull/22#issuecomment-7794727792) on exact head `6566372db32748026dde002b5f8cfa85144d325a`.
- Owner-authorized merge of [PR #22](https://github.com/heyronith/options/pull/22) with `--merge --match-head-commit 6566372db32748026dde002b5f8cfa85144d325a`. Merge commit `f86fd440608a1b282fc2f6f5511cef386f7a5988`.
- Binding dashboard implementation clarifications from that ACCEPT remain in force and are preserved in the merged plan documents. Plan ACCEPT is not dashboard implementation authorization.
- Phase 8 implementation remains gated on Phase 7 engineering ACCEPT and later owner authorization. No FastAPI/React dependencies were added.

### Phase 7 HOLD 7794727064 corrections

Independent engineering HOLD on exact head `64eb74582b36ec5fc10831bee34c234a3eb3a86b` / base `f98b5f428b13e513b2079fea4c93951b792094e9`: [PR #21 comment 7794727064](https://github.com/heyronith/options/pull/21#issuecomment-7794727064). This record is the author correction. It is not independent review. PR #21 is not merged.

Production corrections, limited to the four HOLD findings and accepted Phase 6 fill/exit components:

- Recovery replays durable Phase 7 events instead of the latest snapshot only. Reserve and submit events carry the full intent. Crash injection after journal-before-memory keeps reservations and fills. Restart reconstructs `LiquidityLedger` consumption and fill sequence, restores `RECONCILING` rather than `READY`, and requires current health plus reconciliation before new entries. Graceful and emergency stops persist across restart. Snapshot writes occur after halt. Paper runtime mutations share one in-process writer lock; the open operational store remains the process writer.
- Exits reuse Phase 6 `exit_intent`, `independent_exit_reasons`, `LATENCY_V1_NS`, and `TIMEOUT_V1_NS`. Close quantity is acquired exposure minus pending sells. Missing or invalid contemporaneous bids record unresolved exposure and halt entries with no synthetic flatten. Emergency cancels residual BUY quantity without confirming cancel of `UNKNOWN`, then attempts liquidation or unresolved halt. Graceful stop latches and still permits risk management. Unrealized P&L uses the executable bid.
- Authoritative admission runs at the final clock. Paper submission is checked before journal or reserve. Entries must be BUY against a validated contemporaneous book whose ask equals the candidate limit. Sizing reserves the max limit all-in cost. Committed runtime admits entries only from `READY`. Stops are latched. Timeout transitions into cancel rather than remaining `WORKING`. `CANCEL_PENDING` partial fills stay `CANCEL_PENDING`. Unknown reconciliation requires fill and remaining evidence.
- Session trade and daily dollar limits cannot exceed 5 percent of frozen allocated capital or the hard `$5` / `$100` caps. Allocation cannot fall below invested plus reserved exposure. Config cannot erase incurred daily loss or latched stops. Session day identity and start-of-day baselines are recorded. Daily P&L resets only on a verified rollover after reconciliation. Cash and settled balances are not reset daily. T+1 requires an in-session trade timestamp on the supported 2026 calendar. Negative sell proceeds are recorded, not clamped to zero. The `$100` paper bankroll remains binding.

Regression coverage is in `tests/test_hold_pr21.py` and the updated Phase 7 OMS tests. Kronos, Chronos-2, CRR, `research_paper_v1`, and architecture were not reopened. Collection, real persistence, R2, live orders, and Phase 8 engineering remain off. Committed `paper_submission_enabled` remains false.

Author validation on `phase-07-paper-oms` after HOLD 7794727064 correction:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 427 passed, 11 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 436 passed, 2 skipped (live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off. Scan and CI for the corrected head are recorded with the Phase 7 pull request after they complete.

## December 16, 2026 — PR #20 merged; Phase 7 paper OMS submitted for review

**Owner instruction:** Merge independently accepted PR #20 at exact head `adb29c4f53437c5e41fb910e7281266d881b19c6`. Proceed with Phase 7 capital, risk, and execution, including validated session-level configuration for daily allocated trading capital, maximum risk per trade, maximum daily loss, optional daily net realized profit target, and trading start / graceful stop / emergency stop. Profit targets stop new entries and do not force trades. Existing hard risk limits remain binding. Configuration changes must be validated, versioned, and auditable. Prepare the Phase 8 dashboard plan amendment in parallel. Phase 8 engineering waits for Phase 7 engineering ACCEPT. No real orders or unauthorized data persistence.

### Phase 6 merge

- Independent scoped engineering ACCEPT: [PR #20 comment 7794203595](https://github.com/heyronith/options/pull/20#issuecomment-7794203595) on exact head `adb29c4f53437c5e41fb910e7281266d881b19c6`.
- Owner-authorized merge of [PR #20](https://github.com/heyronith/options/pull/20) with `--merge --match-head-commit adb29c4f53437c5e41fb910e7281266d881b19c6`. Merge commit `f98b5f428b13e513b2079fea4c93951b792094e9`. Local and `origin/main` are at `f98b5f4`.
- ACCEPT is unpromoted fixture research engineering, not real-quote readiness, full OMS, or empirical evidence.
- Binding Phase 7/8 carry-forward from that ACCEPT remains in force: timestamped risk/emergency/session and paired UTC/monotonic clock events; preexisting emergency vetoes entry; emergency at or after the first partial fill cancels residual immediately; preserve individual fill identities, quantity, and notional; halt on unresolved with no synthetic flatten; later forecast exits require a genuinely later complete publication and current paired clock before real-quote research; stale/crossed/invalid books fail closed; metrics remain realized closed-trade subtotals with nullable unavailable baselines.

### Phase 7 engineering

Implementation is on `phase-07-paper-oms` from merged main `f98b5f4`. This record is not independent review.

- Simulated `$100` paper ledger with T+1 settlement, unsettled proceeds not instantly reusable, and unknown settlement freezing entries.
- Whole-contract sizing under settled cash, allocated capital, remaining trade risk, and remaining daily loss. Hard 5%/5% caps remain binding. Session `max_risk_per_trade` and `max_daily_loss` cannot exceed `$5.00`.
- Versioned session configuration is validated and audited before apply. Profit targets stop new entries only. Graceful stop blocks new entries. Emergency stop cancels residual entry quantity immediately and does not flatten an open position.
- Paper/mock order lifecycle persists reservation and intent before simulated side effects. Timeout is not a fill or cancel. Cancel/fill races keep a completed fill. UNKNOWN holds residual reservation until reconciliation. Live Webull submission is unreachable. Committed `paper_submission_enabled`, `order_submission_enabled`, and `live_trading_enabled` remain false. Committed runtime stays out of `TRADING`.
- Restart reconstructs ledger, orders, positions, and daily risk from durable snapshots. Session end records unresolved exposure and halts new entries.

Kronos, Chronos-2, CRR, `research_paper_v1`, and accepted Phase 6 fill semantics were not reopened. Collection, real persistence, R2, live orders, and Phase 8 engineering remain off.

Author validation on `phase-07-paper-oms`:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 413 passed, 11 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 422 passed, 2 skipped (live R2)
```

Scan and CI are recorded with the Phase 7 pull request after they complete.

## December 16, 2026 — Phase 8 dashboard plan amendment submitted for review

**Owner instruction:** Prepare a Phase 8 dashboard plan amendment for independent review covering a local React/TypeScript frontend, FastAPI backend, REST commands and WebSocket updates, capital/risk/session controls, positions/orders/P&L, persistent health, Webull connectivity monitoring, model/storage/hardware health, explicit readiness, and Phase 9 performance views. The dashboard must consume authoritative backend state and must not duplicate trading logic, bypass risk controls, or block the trading engine. Phase 8 engineering waits for Phase 7 engineering ACCEPT.

This plan PR is documentation only. FastAPI and React are proposed, not added. No dashboard implementation is started. This record is not independent review.

See [PHASE8_DASHBOARD_PLAN.md](PHASE8_DASHBOARD_PLAN.md).

## December 16, 2026 — remaining Phase 6 lifecycle HOLD 7793643306 submitted for re-review

**Owner instruction:** Resolve the remaining Phase 6 blockers documented in independent review comment 7793643306. Prioritize chronological event processing, cumulative fill accounting, independent exit scheduling, and accurate performance reporting. Add deterministic numerical regression tests demonstrating correct accounting across multiple partial fills at different prices. Do not introduce new architecture, models, dependencies or strategy policies. No baseline strategy expansion is required if unavailable results are correctly reported. Submit the corrected exact head with completed CI evidence. Phase 7 remains gated.

### Remaining HOLD 7793643306 corrections

Independent targeted HOLD on exact head `4ccc338bb1b43f1c3c98886bc7c49cddf2c76e09` / base `bff776d77939f09f671a5c7d1e721b920d3b6978`: [PR #20 comment 7793643306](https://github.com/heyronith/options/pull/20#issuecomment-7793643306). CI for that submitted head later completed SUCCESS: push 49965132079/job 154009574392 and PR 49965138684/job 154009596028. This record is the author correction of the remaining lifecycle and metric findings. It is not independent review.

Regression tests in `tests/test_hold_pr20_lifecycle.py` were written against the remaining blockers. Production corrections, limited to those findings:

- `_event_loop` applies one chronological state transition per quote or independently scheduled deadline. Entry and exit keep cumulative quantity and consideration; VWAP uses actual notional, not the last fill price. Remaining entry is cancelled when an exit is triggered. Exit quantity is the acquired exposure at that event, and residual exit quantity remains tracked. Partial positions stay open even if the last recorded quote precedes order timeout.
- Time, session, risk, and emergency deadlines are scheduled independently of later healthy books. A deadline without a valid contemporaneous complete book is unresolved; liquidation is not invented. Forecast exits evaluate a supplied later complete batch through the shared scoring path. If no later complete batch is supplied, `forecast_exit_evidence` is the typed missing-evidence value `missing_later_complete_batch`.
- Walk-forward baseline PnL stays nullable through aggregation and reporting. Unavailable baseline is distinct from zero. Closed partial-entry trades use true fill accounting. Unresolved positions are not treated as zero return. Drift `UNDERLYING_CLOSE` is compared only to a matching completed candle close; missing exact labels stay unset. Current-IV is reported as static mark error unless an actual horizon reprice exists. Baseline strategy trades remain unsimulated, so baseline PnL stays unset.

Deterministic numerical coverage includes two-price partial entry and exit VWAP/consideration/net, acquired-quantity chronology between partial fills, emergency cancel of remaining entry, independently scheduled TIME_LIMIT without waiting for a later healthy book, closed partial-entry metrics, nullable baseline aggregation, candle-close drift, and static IV labeling. Kronos, Chronos-2, CRR, `research_paper_v1`, and architecture were not reopened. No new model, dependency, or strategy policy was added. Phase 7 is not started. PR #20 is not merged.

Author validation after HOLD 7793643306 correction on `phase-06-strategy`:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 402 passed, 11 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 411 passed, 2 skipped (live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off.

## December 16, 2026 — Workstream A merged; remaining Phase 6 engineering HOLD submitted for re-review

**Owner instruction:** Workstream A engineering is independently ACCEPTED at exact head `7021bfa1c5433bd7e9ef001ca49c5b486a9a5671`. Merge PR #19 under the existing owner authorization. Preserve all documented activation conditions. Restack PR #20 on the merged main. Resolve the three remaining Phase 6 engineering blockers documented in the independent review. Do not reopen accepted components or expand architectural scope. Submit the corrected exact head for immediate review. Phase 7 remains gated on Phase 6 engineering ACCEPT. All real-data activation and live-order restrictions remain unchanged.

### Workstream A merge and preserved activation conditions

- Independent scoped engineering ACCEPT: [PR #19 comment 7793413836](https://github.com/heyronith/options/pull/19#issuecomment-7793413836) on exact head `7021bfa1c5433bd7e9ef001ca49c5b486a9a5671`.
- Owner-authorized merge of [PR #19](https://github.com/heyronith/options/pull/19) with `--merge --match-head-commit 7021bfa1c5433bd7e9ef001ca49c5b486a9a5671`. Merge commit `bff776d77939f09f671a5c7d1e721b920d3b6978`. Local and `origin/main` are at `bff776d`.
- ACCEPT is default-deny fixture engineering and ownership integration only. It is not G1/evidence, real-data activation, or sustained capacity.
- Binding before real collector activation, not a fixture-engineering reopen:
  - cap cumulative gap journal bytes before append and reset/durably account watermark without duplicate counting
  - integrate loss accounting for bridge drops and terminal watermark
  - verify frame entitlement checks on every read/derive/write
  - prove retention semantics at actual evidence expiration/revocation (not assume expiry grants indefinite retention or mandates destruction without terms)
  - fsync deletion directories before removing tombstone
  - enforce actual per-session authorization and reviewed current scope on the REAL runtime path
  - run bounded full-load/restart checks
- Collection, real persistence, R2, strategy, orders, and live trading remain default-off. Phase 7 is not started.

### Phase 6 restack and remaining engineering HOLD corrections

Independent targeted HOLD on exact head `36442c9fcbcd6a0d96104fc7ac24239d3127273e` stacked on A `7021bfa`: [PR #20 comment 7793414304](https://github.com/heyronith/options/pull/20#issuecomment-7793414304).

PR #20 was restacked onto merged main by merging `origin/main` into `phase-06-strategy`. Restack merge commit `0bda2d7a30bd1f0097cef3106400f8c3f3285570`.

Regression tests in `tests/test_hold_pr20_blockers.py` were written first and failed on restacked `0bda2d7` plus the then-current causal-cycle implementation. Production corrections, limited to the three remaining blockers:

- The event loop keeps the actual first fill/partial timestamp and filled quantity. Hold, risk, session, emergency, and time exits are evaluated on later complete frames, including before the candidate horizon. Risk uses executable-bid liquidation against the 5% trade and daily caps. Emergency is a persisted cycle flag. Forecast exits call `forecast_exit_reasons(still_clears=None)` unless a later complete batch is actually supplied. A partial entry that times out with residual quantity remains an open position and can exit.
- `_load_pairs` binds stored composite refs (`run_id`, clock, dataset, symbol, sequence), checks availability and missing membership, and loads only the session run. Underlying is not joined by option sequence. Durable inputs are immutable `journal/research_session.{run_id}.json` with byte preflight; overwrite or identity mismatch fails closed. Capture provenance is persisted; REAL session data is not serialized as synthetic. The original cycle does not populate `replay_*` by copying its own results. Independent `replay_only=True` reconstructs from durable records; tests compare original results with the reopened replay.
- Baseline strategy PnL is not reported because baseline trades are not simulated with the same causal limits, fills, and fees. `baseline_no_change_net` and `baseline_drift_net` stay unset. Forecast, no-change, current-IV, structural, and drift comparisons are mark/forecast errors against a stored observation at the forecast target timestamp. A missing aligned label abstains; there is no last-ask fallback.

Kronos, Chronos-2, CRR, `research_paper_v1`, and architecture were not reopened. Phase 7 is not started. This record is not independent review. PR #20 is not merged.

Author validation after remaining Phase 6 HOLD correction on restacked main:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 393 passed, 11 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 402 passed, 2 skipped (live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off.

## December 16, 2026 — remaining causal PR #19/#20 HOLD corrections submitted for re-review

**Owner instruction:** address the remaining targeted HOLD findings on PRs #19 and #20. The primary concern is production integration and causal correctness, not additional standalone test helpers. Implement the actual runtime collection adapter and a unified event-driven strategy/replay path. Demonstrate independent reconstruction from durable records after restart, causal entry and exit decisions, and genuine baseline comparisons. Do not manufacture underlying observations, future information, or missing evidence. Resolve the documented blockers without reopening accepted models, pricing algorithms, strategy policy or expanding architecture. Submit corrected heads for independent review. Phase 7 remains gated.

Remaining HOLD reviews:

- PR #19 targeted HOLD on exact head `ed9d85f3fe890fbce394a5233c359b2faf71da0f` ([comment 7793026985](https://github.com/heyronith/options/pull/19#issuecomment-7793026985))
- PR #20 targeted HOLD on exact head `3ad0b2fe93655e13d2fe667705590ffd4f1822d1` ([comment 7793027493](https://github.com/heyronith/options/pull/20#issuecomment-7793027493))

### Phase 6 remaining causal HOLD corrections

Regression tests in `tests/test_hold_pr20_causal.py` were written first and failed on `3ad0b2f`. Production corrections:

- `score_bound_research` revalidates owner health at the final clock, enforces batch publication and validity deadlines, checks option and underlying observational freshness at the current clock, requires clock identity, exact one batch per contract, and actual target timestamps no later than `decision_end`.
- `run_research_cycle` is one event-driven path. Original inputs are persisted to `journal/research_session.json`. Replay and restart reconstruct forecasts, pricing, health, and books from durable session plus stored frames and pair refs. Missing underlying books are not cloned from the option. Sequences are assigned from captured pairs, not hardcoded 2/3. Entry and exit intents use `latency_v1` (`50_000_000` ns). Exit decision, reasons, and contemporaneous bid limit are recorded before a later eligible fill book. Holding uses the candidate horizon.
- Independent restart calls `run_research_cycle(publisher=recovered, replay_only=True)` and does not re-supply caller decision inputs. Journal provenance is taken from stored capture. REAL journal reads use derived authorization, byte preflight, and ownership recheck inside the writer lock. Replay does not append journal rows.
- Walk-forward baselines are no-change/current-IV mark comparisons and labeled drift forecast differences from the same causal inputs. They are not the replay net of the same strategy. Forecast error uses the later stored option mid versus Chronos mark and is not an executable price.

A labeled synthetic fixture cycle produced a candidate, causal entry and exit fills after nonzero latency and a 60 s hold, identical independent restart reconstruction, and distinct baseline/forecast-error fields. Kronos, Chronos-2, CRR, `research_paper_v1`, and architecture were not reopened. Phase 7 is not started. Phase 6 is restacked on Workstream A causal HOLD head `7021bfa1c5433bd7e9ef001ca49c5b486a9a5671`. This record is not independent review.

Author validation after causal HOLD correction on the stacked A+Phase 6 working tree:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 386 passed, 11 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 395 passed, 2 skipped (live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off.

## December 16, 2026 — remaining causal PR #19 HOLD corrections submitted for re-review

**Owner instruction:** address the remaining targeted HOLD findings on PRs #19 and #20. The primary concern is production integration and causal correctness, not additional standalone test helpers. Implement the actual runtime collection adapter and a unified event-driven strategy/replay path. Demonstrate independent reconstruction from durable records after restart, causal entry and exit decisions, and genuine baseline comparisons. Do not manufacture underlying observations, future information, or missing evidence. Resolve the documented blockers without reopening accepted models, pricing algorithms, strategy policy or expanding architecture. Submit corrected heads for independent review. Phase 7 remains gated.

Remaining HOLD review:

- PR #19 targeted HOLD on exact head `ed9d85f3fe890fbce394a5233c359b2faf71da0f` ([comment 7793026985](https://github.com/heyronith/options/pull/19#issuecomment-7793026985))

### Workstream A remaining causal HOLD corrections

Regression tests in `tests/test_hold_pr19_causal.py` were written first and failed on `ed9d85f`. Production corrections:

- Fixture-unlocked nonsynthetic runtime observations traverse the same `RuntimeAnalyticsBridge` → `PendingCapture.from_runtime_bridge` → schema-v2 adapter used by later gated collection. Collection stays off. Authorized REAL runtime origin persists `REAL`, not a synthetic relabel. Synthetic sessions remain `SYNTHETIC`.
- Gap journals are run-scoped (`journal/capture_gaps.{run_id}.jsonl`), append-only, per-row REAL authorized, ownership-rechecked inside the writer lock, bounded, and preserved across restart. Watermarks stay non-market.
- Retention selects expired REAL derived journals and staging independently of doomed parquet, including expired-not-only-revoked evidence. Tombstones use atomic replace and directory fsync. Object and side paths go through `_safe_join`. Recovery rechecks ownership inside the lock.

Kronos, Chronos-2, CRR, `research_paper_v1`, and architecture were not reopened. Phase 7 is not started. This record is not independent review.

Author validation on the Workstream A branch after the causal HOLD correction:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q tests/test_hold_pr19.py tests/test_hold_pr19_remaining.py tests/test_hold_pr19_causal.py tests/test_workstream_a.py tests/test_storage_runtime_integration.py tests/test_decision_frame_replay.py tests/test_review_regressions.py tests/test_parquet_writer.py tests/test_replay_from_parquet.py tests/test_rights_fence.py
# 81 passed
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off.

## December 16, 2026 — remaining PR #19 HOLD corrections submitted for re-review

**Owner instruction:** address the remaining targeted HOLD findings on PRs #19 and #20. Prioritize actual production integration over additional standalone helpers. Do not reopen accepted models, pricing algorithms, strategy policy, or architectural decisions. Submit corrected heads for independent review. Phase 7 remains gated.

Remaining HOLD review:

- PR #19 targeted HOLD on exact head `e773b3ab4ea9b5c778b9ad20e7e590341bd6997d`

### Workstream A remaining HOLD corrections

Regression tests in `tests/test_hold_pr19_remaining.py` were written first and failed on `e773b3a`. Production corrections:

- Capture overflow records bounded in-memory gaps on the owner loop; durability, ownership, provenance, and fsync happen on drain/close. Journal is bounded with a loss watermark and keeps dropped-row provenance. REAL gap journals bind dataset/feed before persist.
- `publish_measure` updates capture stats from the AnalyticsTap/runtime path and records stored frame arrival refs, including observed IV/Greeks when present.
- Authorized REAL fixture pending captures persist as REAL and are not relabeled synthetic.
- Retention cleanup writes a tombstone and replaces the manifest before physical deletion; restart recovers the tombstone. Constructor rebuild skips expired REAL rows so purge can run. Expired/revoked evidence may purge without permitting raw reads. Derived REAL journals and staging leftovers are included in the tombstone commit.
- DuckDB bounds use one authorized snapshot. Unknown retention/derived/revocation keys and flags deny. Identity rebuild uses `feed_for_record`. Decision frames bind referenced products and feeds.

G1 remains unrecorded. Collection, real persistence, R2, orders, and live stay off. Phase 7 is not started.

Author validation after remaining HOLD correction on the Workstream A branch:

```text
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 339 passed, 11 skipped
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off.

## December 16, 2026 — PR #19/#20 HOLD corrections submitted for re-review

**Owner instruction:** independent engineering HOLD reviews are posted on PRs #19 and #20. Address all documented blockers in parallel. Implement actual production components, not disconnected helpers. Demonstrate cumulative integration from market observations through forecasting, pricing, opportunity scoring, causal fills and replay. Add regression tests reproducing each identified defect before correcting it. Do not reopen accepted Kronos, Chronos-2 or CRR algorithms. Avoid unnecessary scope expansion. Submit corrected exact heads for independent review. Phase 7 remains gated on Phase 6 engineering ACCEPT and ownership integration. Preserve all existing safety constraints and the December 17 engineering target.

HOLD reviews:

- PR #19 independent HOLD on exact head `f62df26ca42a4f5ee6cc34e6f8f7a79b11425719`
- PR #20 independent HOLD on exact head `b4301453ab15ca9446bf5d1b47f2c958e58ac438`

### Workstream A HOLD corrections

Regression tests in `tests/test_hold_pr19.py` were written first and failed on the HOLD head. Production corrections:

- Typed G1 clauses: allowlisted products/feeds/source/sinks, exact `fail_closed`, typed `derived_use` and `revocation`, mandatory expected scope
- Retention independent of evidence `until_revoked`; unknown/negative/contradictory windows deny
- REAL sinks limited to parquet/manifest/read/derived/spill/staging; LOG/SQLITE/TEMP deny REAL
- Per-record dataset/product/feed binding; OPRA-only evidence cannot persist equity underlyings
- Readers, identity rebuild, DuckDB aggregates, and replay authorize before exposure; DuckDB requires DERIVED
- `cleanup_expired_real` deletes expired REAL partitions and rewrites the manifest
- Catalog persist/flush requires live root ownership; factory catalog identity includes root lifetime and reload
- `close`/`publish` serialize under `hold_writer`; constructor failure releases the lock
- `ProductionCapture` is the fixture-driven AnalyticsTap path with bounded drop/gap logging; `FixtureCollector` drives that same path; collection remains disabled

G1 remains unrecorded. Collection, real persistence, R2, orders, and live stay off.

### Phase 6 HOLD corrections

Regression tests in `tests/test_hold_pr20.py` were written first and failed on the HOLD head. Production corrections:

- `score_bound_research` binds Phase 4/5 request, forecast batch, pricing batch, observed IV, clock, and book identity; fixture fees cannot enter `research_mode="real"`
- Remaining daily-loss budget constrains `research_quantity`
- Causal fills: no future `available_ns`, same clock domain, observational age, stream lag, side-specific liquidity, residual/idempotent intents, no fill after `valid_until`
- Entry expires at `valid_until`; exits validate book identity/freshness; session exits use headroom
- Exact replay uses recorded `arrival_refs` and reconstructs books; `run_research_cycle` scores/fills/replays the production path
- `ResearchOutcomeJournal` durably records unresolved outcomes under writer ownership
- Walk-forward uses frozen eval config, time-overlap purge, fixture cost-aware metrics, and treats one session as insufficient

Kronos, Chronos-2, and CRR algorithms were not reopened. Phase 7 is not started.

Author validation after HOLD correction:

```text
uv lock --check --python 3.12.13
# Workstream A branch: 327 passed, 11 skipped
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# Combined A+6 working tree before split: 355 passed, 11 skipped
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# Combined A+6 working tree: 364 passed, 2 skipped (live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Defaults remain offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off.

## December 16, 2026 — PR #18 merged; Workstream A and Phase 6 engineering submitted

**Owner instruction:** merge independently accepted PR #18 at exact head `9c4d56897dc384f2e518ec1e5cfc550126511c67`; close superseded PRs #14–#17 unmerged; adopt `research_paper_v1` as the initial unpromoted paper-trading policy; implement Workstream A and Phase 6 in parallel; Phase 7 only after Phase 6 engineering ACCEPT and ownership integration; Phase 8 only after Phase 7 engineering ACCEPT. Remaining engineering phases are authorized subject to independent acceptance. Preserve independent review, risk limits, resource constraints, and activation gates. December 17 remains the architecture target. No real orders, unauthorized expenditure, or real-data persistence before activation gates. Submit each completed engineering workstream for independent review.

Merge verification:

- Independent plan ACCEPT: [PR #18 comment 7791479406](https://github.com/heyronith/options/pull/18#issuecomment-7791479406)
- Merge used `gh pr merge 18 --merge --match-head-commit 9c4d56897dc384f2e518ec1e5cfc550126511c67`
- Local/remote `main` after merge: `a4e76e455c1fce3dc1c8e3a8c27149f9393a41ec` with parents `994f0218a626702e700186e490248a98d8e65a45` and `9c4d56897dc384f2e518ec1e5cfc550126511c67`
- PRs #14–#17 closed unmerged

`research_paper_v1` is adopted as the frozen unpromoted research/paper policy. It is not a validated ranking and is not real money.

### Workstream A engineering (fixtures / default-deny)

Implemented on `phase-03e-3f-real` from merged `main`:

- G1 evidence parser fail-closed on missing marker/fields, expiry, overdue review, revocation, and scope mismatch
- REAL unlock only with complete evidence plus in-process `allow_real_market_persistence`; committed YAML stays false and `rights_evidence_path` stays empty
- Incomplete/fake marker files still deny REAL (`test_fake_g1_marker_cannot_unlock_real`)
- Synthetic trusted paths remain independent of G1
- OS exclusive root lock before dataset/manifest mutation; lock held until explicit close or process exit; lock file is never unlinked
- Second in-process constructor and cross-process holder fail closed
- In-process singleton catalog per resolved catalog path
- DuckDB and replay readers use `LocalCommittedReader` and do not construct a second writer
- Schema v2 nullable IV/Greeks/volume/OI/last/last-trade time; schema v1 remains replayable; v1 seals unchanged
- Fixture collector captures arrivals, frames, membership, missingness, and gaps; collection.enabled remains false
- Retention/revocation enforced on REAL reads and writes, including derived sinks; unknown retention denies
- Defaults: storage/real persistence/collection/R2/orders/live off

This submission is not independent engineering ACCEPT. G1 evidence is unrecorded. No collection session, real persistence activation, R2, or orders.

### Phase 6 engineering (fixtures, causal fills, frozen policy)

Implemented stacked on Workstream A ownership:

- `research_paper_v1` frozen rule: both Chronos and CRR marks must clear ask plus verified fees; disagreement above contemporaneous spread abstains; tie-break shortest horizon, then spread, then `instrument_id`
- PR #18 clarifications encoded: total round-trip fee for actual research quantity via `multiplier * quantity`; all-in reserve; exit attempts scheduled before session/contract decision end with latency/timeout headroom; TIME/SESSION/RISK/EMERGENCY exits independent of new forecast batches; no fill after timeout/cancel or lost eligibility; unresolved exits persisted; source-change liquidity identity
- `conservative_limit_v1` LIMIT fills from post-arrival books only; displayed size consumed once; reobservation of unchanged BBO+`quote_time` does not replenish
- `ranking_score` and probabilities remain unset
- Exact replay rejects missing sequences and lookahead
- Walk-forward harness and insufficient-real-data report; [docs/FORWARD_EVAL_PROTOCOL_V1.md](docs/FORWARD_EVAL_PROTOCOL_V1.md) frozen before any sample
- `strategy.enabled` remains false in committed YAML

Phase 7/8 are not started. No paper-loop activation, orders, or promotion claim.

Author validation commands:

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
uv run --locked python scripts/scan.py
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
```

Observed so far:

```text
uv lock --check --python 3.12.13
# lock valid
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# Workstream A: 314 passed, 11 skipped
# Phase 6 working tree: 329 passed, 11 skipped (9 weighted + 2 live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
defaults: offline/mock; forecasting/pricing/strategy/storage/collection/R2/orders/live/real persistence off
```

```text
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# Combined A+6 working tree weighted: 338 passed, 2 skipped (live R2)
```

## December 16, 2026 — consolidated remaining-architecture plan revision submitted

**Owner instruction:** independent reviews are posted on PRs #14–#17. Workstream A and Phase 7 plans are accepted subject to binding requirements. Phases 6 and 8 require targeted revisions. Define an explicit versioned research strategy that can paper trade before profitability is established. Separate production engineering acceptance from empirical strategy validation. Correct conservative fill semantics. Eliminate circular dependencies among engineering acceptance, collection authorization, and forward testing. Consolidate overlapping plan PRs into one documentation head. Do not reopen accepted forecasting or pricing algorithms. Preserve the December 17 engineering target and all safeguards.

Independent reviews:

- Phase 6 HOLD: [PR #14 comment 7791190877](https://github.com/heyronith/options/pull/14#issuecomment-7791190877)
- Workstream A ACCEPT with binding requirements: [PR #15 comment 7791190343](https://github.com/heyronith/options/pull/15#issuecomment-7791190343)
- Phase 7 ACCEPT with binding conditions: [PR #16 comment 7791191382](https://github.com/heyronith/options/pull/16#issuecomment-7791191382)
- Phase 8 HOLD: [PR #17 comment 7791191930](https://github.com/heyronith/options/pull/17#issuecomment-7791191930)

Revision artifacts:

- [docs/RESEARCH_PAPER_POLICY_V1.md](docs/RESEARCH_PAPER_POLICY_V1.md) — frozen unpromoted `research_paper_v1` and causal `conservative_limit_v1`
- [docs/REMAINING_ARCHITECTURE_SEQUENCE.md](docs/REMAINING_ARCHITECTURE_SEQUENCE.md) — engineering / activation / empirical layers with no circular gates
- revised [PHASE3E_3F_REAL_PLAN.md](PHASE3E_3F_REAL_PLAN.md), [PHASE6_PLAN.md](PHASE6_PLAN.md), [PHASE7_PLAN.md](PHASE7_PLAN.md), [PHASE8_PLAN.md](PHASE8_PLAN.md)

PRs #14–#17 remain superseded overlapping heads and must not be merged independently. This record is not independent review. No implementation, collection, real persistence, or orders.

December 17 remains the owner engineering target. It does not waive review, evidence, or session gates.

Plan-PR validation on this working tree before commit:

```text
uv lock --check --python 3.12.13
# lock check exit 0; 102 packages
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 302 passed, 11 skipped (9 weighted + 2 live R2)
uv run --locked python scripts/scan.py
# pre-commit index/history scan passed; post-commit scan required before push
PHASE5_PLAN.md unchanged versus main
defaults unchanged: offline/mock, forecasting/pricing disabled, storage/R2/orders/live/real persistence off
```

## December 16, 2026 — Phase 5 merged; remaining-architecture planning base

Phase 5 synthetic engineering was independently accepted at [PR #13 comment 7782814596](https://github.com/heyronith/options/pull/13#issuecomment-7782814596) on exact head `9e41c8b0bc58b52f13929f90416dcbfdd86e458c` and merged as `994f0218a626702e700186e490248a98d8e65a45` after owner approval of CRR, V1 cash-ex-date eligibility, exclusive single-process writer/catalog ownership, and explicit merge authorization. Accepted forecasting and pricing algorithms remain closed. Defaults remain offline/mock with forecasting, pricing, storage, R2, orders, live, and real persistence off.

## December 16, 2026 — Phase 5 cumulative runtime reliability HOLD corrections submitted

**Owner authorization:** resolve the cumulative runtime reliability findings in independent review [PR #13 comment 7779786898](https://github.com/heyronith/options/pull/13#issuecomment-7779786898). Investigate the intermittent storage-worker failure and capture actionable exception diagnostics. Serialize catalog, manifest, and Parquet publication. Complete remaining forecast-value provenance checks. Document and enforce the proposed CRR production eligibility restrictions, subject to owner approval. Run cumulative offline and weighted validation. **No merge, G1 investigation, real-money execution, real-data persistence, or Phase 6.**

This submission is not the independent production-engineering acceptance review. The author cannot count this record as that review. Owner structural-engine approval and owner approval of the CRR eligibility restriction remain required before merge.

### Findings resolved in this correction

1. The prior CI failure `worker_errors == 1` in `test_integrated_runtime_persists_rows_and_isolation` still has no captured underlying exception. Forty local repeats of that test before this correction did not reproduce the flake. The isolation test shares one `LocalParquetPublisher` and `RightsFence` across two `AnalyticsTap` workers. AnalyticsTap now records bounded worker exception type, message, and traceback, and the isolation assertions include that summary. This record does not claim the shared-writer race was the proven root cause of the CI failure.
2. Background seal, catalog persistence, budget checks, dedup, identity, manifest, and Parquet commits for one storage root now run under a process-local reentrant writer authority. Catalog persist/register/flush is serialized on the catalog. Owner-loop enqueue reads an immutable catalog snapshot and does not acquire the writer fence. Nested same-thread acquires are allowed; concurrent threads for the same root are serialized.
3. Deterministic overlapping disjoint and duplicate publication tests wait on a barrier, then require both commits or idempotent identity, catalog seals, checksums, close/drain, and concurrent writer occupancy of 1. The targeted isolation/concurrency tests were repeated locally.
4. Publication binds scenario numeric spot/IV to the exact Kronos/Chronos source quantiles. Expected horizons, model names, inference policy, and max path length are bound to the revalidated request and operational forecast config, not solely to self-declared batch metadata.
5. CRR remains the intended engine for supported physically settled 100-multiplier American contracts. V1 trade eligibility fail-closes on any scheduled cash ex-date during remaining contractual life. A known empty schedule is allowed. Unknown schedules remain rejected. Nonempty discrete-schedule CRR marks remain diagnostic/reference only. This is a scope restriction pending owner approval, not a temporary algorithm replacement. The accepted Vega, admission, and lifecycle behavior is unchanged.

### Validation commands

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
uv run --locked python scripts/scan.py
```

Observed:

```text
uv lock --check --python 3.12.13
# lock valid; 102 packages
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 302 passed, 11 skipped (9 weighted + 2 live R2)
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 311 passed, 2 skipped (live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
pre-correction local isolation repeats: 40/40 passed
post-correction isolation + writer-authority repeats: 20/20 passed
defaults: pricing.enabled=false, risk_free_rate=null, forecasting.enabled=false, orders/live/real persistence off
```

No new numerical, model, or capacity sweep was run. Previously reported 32-bar `8/8/8` and 256-bar `2/2/2` repeats remain capacity evidence, not certification. Carry-forward gates remain owner enqueue tail, real health/as-of, actual dividend-approximation validation, and real predictive/live gates.

Independent Phase 5 production-engineering acceptance is requested for this correction head. Do not merge. G1, real-data accuracy, real persistence, real-money execution, and Phase 6 remain deferred.

## December 16, 2026 — Phase 5 final targeted HOLD corrections submitted

**Owner authorization:** proceed with the remaining Phase 5 corrections in independent review [PR #13 comment 7774890788](https://github.com/heyronith/options/pull/13#issuecomment-7774890788). Complete the remaining atomic publication, freshness, and forecast-identity corrections. Retain previously accepted functionality. Preserve the two-second freshness gate and existing risk controls. **No merge, G1 investigation, real-money execution, real-data persistence, or Phase 6.**

This submission is not the independent production-engineering acceptance review. The author cannot count this record as that review. The remaining-calendar CRR American engine remains a candidate for the scoped V1 universe pending independent acceptance. Owner structural-engine approval is still required before merge. This correction does not authorize live orders, real persistence, or a production-acceptance claim of executable currency.

### Final targeted HOLD findings resolved in this correction

1. `PricingRegistry.publish` still holds the shared health lock. After the final forecast revalidation callback it resamples the paired clock, rechecks current health, and runs `_fresh` against the returned immutable forecasts and the new time. It does not invoke another expensive revalidation callback before stamp/commit. Deterministic tests advance the replay clock only during that final revalidation past the 2 s gate or `decision_end` and require no consumable publication.
2. The same final commit validation uses the returned exact forecast records. Scenario horizons must match the expected set and complete 3x3 grid. Each scenario must carry the Kronos underlying-close and Chronos IV source IDs for that horizon. Each comparison must bind the Chronos observed-mid record’s target, model, contract, horizon, and premium. Membership of a wrong in-batch forecast ID is rejected. The model validator rejects a valid batch that omits a whole expected horizon.
3. CRR remains the accepted remaining-calendar American candidate for V1 synthetic evaluation: 0DTE remaining contractual time, escrowed discrete-dividend approximation, lattice delta/gamma/theta, and nullable unstable Vega. Unsupported conditions fail closed: non-American CRR exercise, negative or non-finite rate, unknown dividends, double-counted yield/schedule, non-physical settlement, and multiplier other than 100. These checks do not change the accepted Vega algorithm. QuantLib date-level American remains reference-only. Theoretical marks are not executable bid/ask.

### Scope retained

Accepted Vega, occupancy cap 2 at 256 bars, deadline-aware admission, diagnostic-invalid storage, worker lifecycle fencing, lattice Gamma, and the 2 s gate are unchanged. No new numerical, model, or capacity sweep was run for the unchanged algorithm. Previously reported repeats remain the capacity evidence: 32-bar fully valid `8/8/8` and 256-bar fully valid `2/2/2` on the submitted narrowed-HOLD measurement, with earlier same-session variability and a 256-bar owner enqueue p95 of `212.919 ms`. Those figures are not capacity or hot-path certification. Carry-forward gates remain owner enqueue tail, real health/as-of, actual dividend-approximation validation, and real predictive/live gates.

### Validation commands

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
uv run --locked python scripts/scan.py
```

Observed:

```text
uv lock --check --python 3.12.13
# lock valid; 102 packages
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 294 passed, 11 skipped (9 weighted + 2 live R2)
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 303 passed, 2 skipped (live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
defaults: pricing.enabled=false, risk_free_rate=null, forecasting.enabled=false, orders/live/real persistence off
```

Defaults remain offline/mock, `forecasting.enabled=false`, `pricing.enabled=false`, `risk_free_rate=null`, Kronos-mini / Chronos-2, orders/live/real persistence off, risk caps 5%/5%, one open position, no leverage.

Independent Phase 5 production-engineering acceptance is requested for this focused correction head. Do not merge. G1, real-data accuracy, real persistence, real-money execution, and Phase 6 remain deferred.

## December 16, 2026 — Phase 5 narrowed HOLD corrections submitted


**Owner authorization:** resolve the three remaining findings in independent Phase 5 narrowed HOLD [PR #13 comment 7773644569](https://github.com/heyronith/options/pull/13#issuecomment-7773644569). Preserve existing dependencies, models, risk limits, and the two-second freshness gate. Do not reopen the accepted Gamma or worker-lifecycle work. **No merge, G1 investigation, real-data persistence, live trading, or Phase 6.**

This submission is not the independent acceptance review. The author cannot count this record as that review. The remaining-calendar CRR American engine is still a candidate pending independent acceptance. Owner approval is required before any merge of that structural engine change.

### Narrowed HOLD findings resolved in this correction

1. CRR Vega no longer uses `max(0.01, 0.5*vol)`. Production Vega is a convergence-controlled local bump/reprice over `{0.02, 0.01, 0.005}` with the actual two-sided denominator. Near the IV boundary it uses a one-sided derivative. The first successive pair that agrees within `max(2e-6, 0.05 * scale)` is accepted; otherwise Vega is null. Rho uses a `0.001` rate bump with the actual denominator, one-sided near a zero rate. `price_crr_american` builds the CRR tree once for NPV and lattice delta/gamma/theta. Non-ATM 0DTE call cases are checked against the analytical BSM local Vega with absolute and relative tolerances. American-put Vega is checked against the independent lattice, not BSM. The previous oversized 200-step S=98 Vega `0.246725848512` and S=95 Vega `0.000440349904` are rejected by those tests.
2. A valid `PricingBatch` with scenarios now requires a complete scenario-price set, the exact 3x3 grid on every present horizon, a comparison for every horizon, joined median scenario inputs, matching structural median marks, direct Chronos premium, and direct forecast identity in `forecast_ids`. Production `PricingRegistry.publish` requires forecast revalidation, resamples the authoritative clock immediately before commit, and stores invalid batches as diagnostic-only records. Consumable `get`/`snapshot` still return only valid publications.
3. Occupancy admission remains configured at 8. At 256 context bars the worker applies a provisional conservative occupancy cap of 2. Admission also requires remaining request deadline to cover `service_estimate * (occupied + 1)`, using a 250 ms floor at 32 bars and a 700 ms floor at 256 bars, raised by recent p95 service time when that is larger. The queue is ranked by remaining deadline, then `request_id`. Ranking does not enable trades. The 2 s freshness gate is unchanged. These occupancy caps are a documented smaller operational envelope, not 8/8 capacity.

### Vega evidence

No-dividend remaining-calendar 0DTE, `K=100`, `T=0.0015962709284627093`, `r=0.05`, `σ=0.25`:

| Spot | Analytical local Vega | CRR 200 / 400 / 800 |
|---|---|---|
| 98 | 0.207349668506 | 0.209243270111 / 0.209611970716 / 0.208077242792 |
| 95 | 0.000003038189 | 0.000002651882 / 0.000003137095 / 0.000003320215 |
| 102 | 0.221986954069 | 0.222605952245 / 0.219323335437 / 0.221047902128 |
| 100 | 1.593774065740 | 1.591783009031 / 1.592778177113 / 1.593275997172 |

American put S=98 0DTE CRR 200-step Vega `0.176431184965` vs European BSM `0.207349668506`; the lattice is the American oracle. IV `0.004` 200-step Vega is null. ATM multi-day remaining-calendar `T=0.01255517503805175` analytical Vega `4.467180326813`; CRR 100/200/400/800 Vega `4.456024481862` / `4.461597833519` / `4.464387183893` / `4.465782520594`. These are engineering checks, not exact American derivative claims.

### Measured synthetic evidence

`scripts/benchmark_pricing_pipeline.py`, queued forecast and pricing workers, owner heartbeat, advancing wall clock, unchanged 2 s gate, fully valid publications only, three repeats per context. Capacity is not certified from one run.

Final submitted repeats:

| Context | Fully valid publications | Admitted | Unique admission rejections | Peak occupancy | Owner enqueue p50 | Pricing p50 |
|---|---|---|---|---|---|---|
| 32 | 8 / 8 / 8 | 8 / 8 / 8 | 0 / 0 / 0 | 2 / 2 / 1 | 0.224 / 0.288 / 0.238 ms | 207.71 / 202.52 / 214.44 ms |
| 256 | 2 / 2 / 2 | 2 / 2 / 2 | 5 / 6 / 6 | 1 / 1 / 1 | 2.176 / 4.354 / 2.729 ms | 570.61 / 424.73 / 470.55 ms |

32-bar terminal outcomes on these three runs were all `published_fully_valid`. Request ages were about `1790.17`, `1939.13`, and `1819.24 ms`. 256-bar fully valid ages were about `1607.44`, `1627.50`, and `1328.54 ms`. 256-bar remaining contracts fail closed as deadline-uncoverable or stale; one 256-bar run left one forecast-unready request `not_enqueued`. Owner enqueue p95 on 256-bar run 2 was `212.919 ms`. RSS was about 975–983 MB. Same-session earlier repeats, before occupancy instrumentation, were not identical: 32-bar fully valid included a 7, and 256-bar fully valid included a 3 after sequential rotation under the occupancy cap of 2. Observed conservative fully valid envelope is therefore not a single-run 8/8 or 2/8 certification. Configured occupancy 8 remains the default ceiling; the 256-bar operational cap stays 2 until repeated measurements establish a higher safe cap.

### Validation commands

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
PYTHONUNBUFFERED=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing python -u scripts/benchmark_pricing_pipeline.py
uv run --locked python scripts/scan.py
```

Observed:

```text
uv lock --check --python 3.12.13
# lock valid; 102 packages
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 289 passed, 11 skipped (9 weighted + 2 live R2)
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 298 passed, 2 skipped (live R2)
PYTHONUNBUFFERED=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing python -u scripts/benchmark_pricing_pipeline.py
# 3 repeats: 32-bar fully valid 8/8/8; 256-bar fully valid 2/2/2 inside the unchanged 2 s gate; not a capacity certification
uv run --locked python scripts/scan.py
# index and reachable history scan passed
defaults: pricing.enabled=false, risk_free_rate=null, forecasting.enabled=false, orders/live/real persistence off
```

Defaults remain offline/mock, `forecasting.enabled=false`, `pricing.enabled=false`, `risk_free_rate=null`, Kronos-mini / Chronos-2, orders/live/real persistence off, risk caps 5%/5%, one open position, no leverage.

Independent Phase 5 acceptance is requested for this narrowed HOLD correction head. Do not merge. G1, real-data accuracy, real persistence, live trading, and Phase 6 remain deferred.

## December 16, 2026 — Phase 5 re-review HOLD corrections submitted

**Owner authorization:** resolve the targeted findings in independent Phase 5 re-review HOLD [PR #13 comment 7772915659](https://github.com/heyronith/options/pull/13#issuecomment-7772915659). Preserve the two-second freshness gate, existing dependencies, risk limits, model selection, and disabled defaults. **No merge, G1 investigation, real-data persistence, live trading, or Phase 6.**

This submission is not the independent re-review. The author cannot count this record as that review. The remaining-calendar CRR American engine is still a candidate pending independent acceptance. Owner approval is required before any merge of that structural engine change.

### Re-review HOLD findings resolved in this correction

1. CRR production Greeks no longer use the `$0.01` spot bump. Delta and gamma are taken from the first and second CRR layers. Theta uses one remaining-calendar CRR step and is null when that step would price at or after `decision_end`. Vega and rho use a documented 0.01 / 0.001 reprice. Unsupported Greeks are null. The independent reference for the no-dividend ATM remaining-calendar fixture is analytical BSM; a separate test-only CRR lattice is the oracle for production lattice values and the dividend/early-exercise cases. Grid sweep is 100/200/400/800 for call/put, 0DTE, near `decision_end`, off-grid ex-date, and near-exercise discrete dividends. Discrete dividends remain an escrowed approximation: prepaid remaining cash is added back on pre-ex nodes. Off-grid ex-dates sit on the enclosing CRR step. That is not exact dividend or early-exercise dynamics.
2. Pricing-worker admission, close, failure, and commit checks share one worker lock. Terminal failure discards queued work and stops further compute/publish. Inflight payload bytes stay reserved until `finally`. Cached pricing batches are cleared on close or fail-closed. Deterministic tests cover close racing admission/commit and fail-closed after the configured consecutive-failure bound.
3. `PricingRegistry` samples the authoritative paired clock inside the shared health lock at commit and read. Caller stamps are not trusted. Negative request age, future publication stamps, `decision_end`, contractual expiry, and earliest forecast expiry hide or reject the batch. Commit revalidates the complete expected forecast set. `PricingBatch.valid` requires every required scenario and comparison mark, or an explicit invalid status with matching scenario IDs/count/target. Input identity binds contract terms, observed spot/IV, rate, dividend values/schedule, CRR steps, engine policy, and forecast path policy. `batch_id` is that identity.
4. A known empty discrete dividend schedule keeps `dividend_schedule_kind=discrete_schedule` and still prices the European comparison with yield 0. Non-empty discrete schedules still omit that comparison. The empty-BASE path is tested end-to-end through the worker.
5. The queued benchmark now counts only fully valid publications: valid base, every scenario mark, every structural comparison, matching scenario count. Occupancy admission remains 8. That ceiling is not 256-bar admission feasibility. The 2 s gate is unchanged.

### Measured synthetic evidence

No-dividend ATM remaining-calendar fixture, `S=K=100`, `T=0.01255517503805175`, `r=0.05`, `σ=0.25`: analytical BSM gamma `0.142321562647`. Production 200-step lattice gamma `0.1428586364426442`. Grid 100/200/400/800 gamma `0.14340136261082712` / `0.1428586364426442` / `0.1425893985707295` / `0.142455306055902`. 0DTE remaining-calendar 200-step gamma `0.40088002587417315` against analytical `0.3993743260799058`. Near `decision_end` at 60 s remaining, lattice theta is null because one CRR step would cross eligibility. Escrowed off-grid `$1` dividend 200-step NPV `0.7064739786528252`. These are engineering checks, not exact American derivative claims.

`scripts/benchmark_pricing_pipeline.py`, queued forecast and pricing workers, owner heartbeat, advancing wall clock, unchanged 2 s gate, fully valid publications only:

| Context | Forecast completed/stale-fenced | Fully valid publications inside 2 s | Pricing p50 | Queue wait p50 | RSS |
|---|---|---|---|---|---|
| 32 | 8 / 0 | 7 | 171.84 ms | 11.10 ms | 1046 MB |
| 256 | 4 / 5 | 2 | 530.42 ms | 8.80 ms | 1046 MB |

32-bar terminal outcomes: 7 `published_fully_valid`, 1 `queued_without_fully_valid_publication`. Those 7 ages were about `1778.22 ms`. 256-bar terminal outcomes: 2 `published_fully_valid`, 1 `queued_without_fully_valid_publication`, 5 `not_enqueued`; one later pricing job failed closed as stale. 256-bar fully valid ages were about `1537.21 ms`. Occupancy admission remains 8; measured conservative fully valid 256-bar capacity on this run is 2, not 8. This is this machine’s synthetic engineering measurement after the Greek/publication corrections, not a capacity certification. The previous 4/8 figure used incomplete validity and is not guaranteed capacity.

### Validation commands

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
PYTHONUNBUFFERED=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing python -u scripts/benchmark_pricing_pipeline.py
uv run --locked python scripts/scan.py
```

Observed:

```text
uv lock --check --python 3.12.13
# lock valid; 102 packages
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 286 passed, 11 skipped (9 weighted + 2 live R2)
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 295 passed, 2 skipped (live R2)
PYTHONUNBUFFERED=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing python -u scripts/benchmark_pricing_pipeline.py
# 32-bar fully valid queued publications 7/8; 256-bar fully valid queued publications 2/8 inside the unchanged 2 s gate
uv run --locked python scripts/scan.py
# index and reachable history scan passed
defaults: pricing.enabled=false, risk_free_rate=null, forecasting.enabled=false, orders/live/real persistence off
```

Defaults remain offline/mock, `forecasting.enabled=false`, `pricing.enabled=false`, `risk_free_rate=null`, Kronos-mini / Chronos-2, orders/live/real persistence off, risk caps 5%/5%, one open position, no leverage.

Independent Phase 5 re-review is requested for this HOLD correction head. Do not merge. G1, real-data accuracy, real persistence, live trading, and Phase 6 remain deferred.

## December 15, 2026 — Phase 5 HOLD corrections submitted for independent re-review

**Owner authorization:** resolve all findings in independent Phase 5 HOLD [PR #13 comment 7760431755](https://github.com/heyronith/options/pull/13#issuecomment-7760431755). Preserve risk limits, models, resource constraints, and disabled defaults. **No further G1 investigation, real-data persistence, live trading, merge, or Phase 6.**

This submission is not the independent re-review. The author cannot count this record as that review.

### HOLD findings resolved in this correction

1. Pricing publication is an immutable `PricingBatch` with request/forecast IDs, contract terms, observed spot/IV provenance, assumption versions, compute/publication stamps, request monotonic stamp, and health epoch/generation/run/domain/revision. `PricingRegistry` shares the owner health fence, rechecks health and the 2 s gate at commit and read, invalidates on health change or shutdown, and does not expose an unguarded mutable result deque. Observed spot/IV are bound to the same cutoff, underlying, and contract. A commit-hook interleaving test changes health between validation and commit and requires fail-closed publication.
2. `PricingUnavailable` and unexpected worker exceptions are supervised. Consecutive failures fail closed after the configured bound. Queue occupancy counts inflight work and full payload bytes. Close drains the queue, blocks admission, and does not publish after stop. Recovery after a single library failure is tested; the worker thread stays alive.
3. American intraday maturity is handled by an in-repo CRR engine on remaining-calendar Actual365Fixed T, including nights, weekends, and 0DTE remaining contractual time. QuantLib 1.44 date-level American remains labeled reference evidence. QuantLib 0DTE still fails closed. Library pins, wheel build, and the remaining-calendar maturity convention are unchanged. This architectural choice is submitted for independent review.
4. Base structural marks are published separately from horizon-specific median-spot/median-IV scenario comparisons at the matching Chronos target. Comparisons carry scenario inputs, target timestamp, and direct forecast identity. No averaging or probability weights. Known empty discrete schedules keep their kind and version. Unknown schedules still fail closed. Unsupported or out-of-maturity dividends are rejected. Worker scenario valuation after the last ex-date uses the remaining schedule at that target.
5. Cumulative validation uses the actual queued forecast and pricing workers while the owner runtime stays alive, republishes heartbeat health, and continues risk-bus activity. The worker clock advances with wall monotonic time so the 2 s gate is real. Tests no longer stop the runtime and call `price_request` serially.
6. Measured 256-bar 8-contract queued admission under the unchanged 2 s gate: **4** complete valid published batches. Excess contracts fail closed as stale. The 2 s gate was not widened. 32-bar 8-contract queued publication remained 8/8. These are this machine’s synthetic engineering measurements, not capacity certification.

### American solution, alternatives, tradeoffs

Chosen: keep OpenGreeks 0.2.0 and QuantLib 1.44; keep Actual365Fixed remaining-calendar economic maturity; add CRR American structural pricing on that exact remaining time; fence QuantLib date-level American as reference only.

Alternatives not taken, because they would switch library/build or change the maturity convention without separate owner approval:

- rebuild QuantLib with intraday Date support
- treat date-level QuantLib as the structural American mark
- fail closed all same-calendar-day American prices, including remaining overnight contractual time
- substitute a European formula for American contracts

Tradeoff: CRR is an in-repo tree, not a vendor American engine. Date-level QuantLib numbers remain useful reference evidence and are not claimed as intraday-faithful structural marks. Theoretical marks remain non-executable.

Measured synthetic ATM American, valuation 2026-12-14 10:00 ET, contractual expiry 2026-12-18 23:59 ET, `r=0.05`, `σ=0.25`, zero yield: CRR 200-step NPV `1.147411322952577`. Grid 100/200/400: `1.1460171937900563` / `1.147411322952577` / `1.148109056548645`. CRR delta/gamma/theta-year/vega/rho: `0.5145066214116034` / `5.631112838437868` / `-46.93677627625341` / `4.461599862075616` / `0.631566117865745`. Independent CRR spot/vol/rate bumps match delta within the recorded test tolerance. CRR 0DTE remaining-calendar T `0.001596270928462709284627092846` priced `0.40196501197372764`. QuantLib date-level reference on the multi-day fixture remains NPV `1.0714969342712122` with unchanged date-level T across a 60 s same-day valuation advance. Same-day CRR T and NPV change.

### Cumulative queued measurements

Weighted freeze→forecast→queued price, 32 bars, one contract, owner loop alive: 45 forecasts, 45 unweighted scenarios, forecast inference `124.53 ms` on the warmed diagnostic run and `221.60 ms` request age at publication on the cleaned run, full-batch price `102.37 ms`, queue wait `5.45 ms`, owner enqueue+bus p50 `0.03 ms` / p99 `1.77 ms`, heartbeat count `17`, runtime `ready` at publication, RSS `1029.53 MB`. Observed spot was the synthetic runtime bid `1` against strike `100`; the bound theoretical mark was `0.0`. That mark is not an executable bid/ask.

`scripts/benchmark_pricing_pipeline.py`, queued forecast and pricing workers, owner heartbeat, advancing wall clock, 2 s handoff/publication gate, warm models before the as-of clock:

| Context | Forecast completed/stale-fenced | Complete valid batches inside 2 s | Pricing p50 | Queue wait p50 | RSS |
|---|---|---|---|---|---|
| 32 | 8 / 0 | 8 | 153.06 ms | 8.84 ms | 1015 MB |
| 256 | 6 / 3 | 4 | 384.46 ms | 8.67 ms | 1048 MB |

256-bar 8-contract queued pricing did **not** keep all contracts inside the 2 s gate. Peak complete valid batches were 4, with request age about `1764.82 ms`. One later pricing job failed closed as stale. Forecast stale-fenced count includes work still in flight when the measurement window ended. Occupancy admission remains 8; the 2 s freshness gate is the fail-closed bound for excess 256-bar work. Proposed architecture latency targets remain unmeasured as targets.

### Validation commands

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
PYTHONUNBUFFERED=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing python -u scripts/benchmark_pricing_pipeline.py
uv run --locked python scripts/scan.py
```

Observed:

```text
uv lock --check --python 3.12.13
# lock valid; 102 packages
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 282 passed, 11 skipped (9 weighted + 2 live R2)
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 291 passed, 2 skipped (live R2)
PYTHONUNBUFFERED=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing python -u scripts/benchmark_pricing_pipeline.py
# 32-bar queued complete valid batches 8/8; 256-bar queued complete valid batches 4/8 inside the unchanged 2 s gate
uv run --locked python scripts/scan.py
# index and reachable history scan passed
defaults: pricing.enabled=false, risk_free_rate=null, forecasting.enabled=false, orders/live/real persistence off
```

Defaults remain offline/mock, `forecasting.enabled=false`, `pricing.enabled=false`, `risk_free_rate=null`, Kronos-mini / Chronos-2, orders/live/real persistence off, risk caps 5%/5%, one open position, no leverage.

Independent Phase 5 re-review is requested for the HOLD correction head. Do not merge. G1, real-data accuracy, real persistence, live trading, and Phase 6 remain deferred.

## December 15, 2026 — Phase 5 5A–5H submitted for independent acceptance

**Owner authorization:** accept independent Phase 5 plan review [PR #12 comment 7759190378](https://github.com/heyronith/options/pull/12#issuecomment-7759190378); merge PR #12 at exact accepted head `acfb4b7185e41903542f248270829b538bf91c28`; implement 5A–5H with the review clarifications; authorize pinned OpenGreeks/QuantLib installs; complete numerical, Greek, American/dividend, intraday time, joint-scenario, and cumulative benchmark validation; submit for independent Phase 5 acceptance. **G1 remains deferred. No real-data persistence, live trading, or Phase 6.**

### Plan merge

PR #12 merged at `0aef8510b83440b1d87cdeab3e93f58567b10808`. Merge parents are `0c50618` and accepted plan head `acfb4b7`. Implementation is on `phase-05-pricing`. Defaults remain offline/mock, `forecasting.enabled=false`, `pricing.enabled=false`, Kronos-mini / Chronos-2, and `pricing.risk_free_rate=null`.

### Binding review clarifications implemented

1. Economic maturity uses Actual365Fixed remaining **calendar** nanoseconds, including nights/weekends. `decision_end_ns` is a trading/repricing eligibility boundary, not contractual maturity. No price at or after `decision_end`. Remaining-session time is a labeled proxy, not the year fraction.
2. QuantLib Python 1.44 wheel: `ql.Date(14, 12, 2026, 10, 0, 0)` raises `QuantLib was not compiled with intraday support`. Same-calendar-day American 0DTE fails closed. Multi-day American uses QuantLib date-level Actual365Fixed and persists independent remaining-calendar T separately. European OpenGreeks is comparison only and is not substituted for American contracts.
3. Inference identity now versions `single_horizon_v1` vs `operational_max_path_v1` and max path length. Mixed-policy registry publication fails closed. Operational worker publishes an atomic complete batch. Pricing handoff requires the exact expected model/target/horizon/contract/policy set, same run/domain/health epoch/cutoff, and actual monotonic freshness at handoff and publication. Compute, reuse, and publication stamps are stored separately. Weighted committed replay uses the operational 15-step worker path.
4. Joint scenarios are an unweighted 3×3 spot/IV cross-grid at the actual shared target timestamp. Scenario prices use remaining economic maturity and the remaining dated dividend schedule at the target. Direct Chronos observed-mid stays a separate comparison. No probability weights, averaging, or invented bid/ask. Queue item/byte bounds, scenario-count bound, and a bounded result cache are configured.
5. Pins/licenses/ARM64 wheels installed and measured locally. CI has a pricing-enabled offline lane. Default pricing stays off.

### Pins and install

```text
uv lock --python 3.12.13
uv sync --extra dev --extra storage --extra forecast --extra pricing --locked
```

Observed local CPython 3.12.13 ARM64:

| Package | Version | License | Wheel | SHA-256 |
|---|---|---|---|---|
| opengreeks | 0.2.0 | MIT | `opengreeks-0.2.0-cp39-abi3-macosx_11_0_arm64.whl` | `7379af064ace12513a9a945ea8757e5a2fe231f6b77abf175994f2353a457b8e` |
| QuantLib | 1.44 | BSD-3-Clause | `quantlib-1.44-cp39-abi3-macosx_11_0_arm64.whl` | `202a97b6363718d4dcb6b0e5727a9f6c309ddeafb1a1d02f3e1d30060f187da3` |

Linux CI wheels are also locked: OpenGreeks manylinux x86_64 `bb832b3bfeaa89d9b4bd698d738d44a69eff1e7006ee84ec9cc49f3cd3d8bd21`; QuantLib manylinux x86_64 `60394d8c7f39a9c84a96da509c099e5f84fee50bf6b660fcf9515703fa4abb9b`. See [config/pricing_pins.yaml](config/pricing_pins.yaml).

### Measured numerical evidence (synthetic; not vendor claims)

Independent Hull-style call `S=42,K=40,T=0.5,r=0.10,σ=0.20,q=0`: `4.759422392871535`. OpenGreeks matched the independent remaining-calendar European reference and converted Greeks on the synthetic multi-day fixture: delta `0.5145247555484618`, raw vega `4.46718032681304`, raw theta/year `-46.99067174347016`.

American FD ATM call, valuation 2026-12-14 10:00 ET, contractual expiry 2026-12-18 23:59 ET, `r=0.05`, `σ=0.25`, zero yield: NPV `1.0714969342712122`. Grid 50/200/400: `1.0732723644057047` / `1.0714969342712122` / `1.0714109071374422`; `|200-400|=8.60e-05`. Same-date QuantLib European analytic comparison is within `0.01`. OpenGreeks remaining-calendar European mark on the same inputs was `1.1488072307276715` because remaining-calendar T `0.01255517503805175` differs from QuantLib date-level T `0.010958904109589041`. Remaining-session proxy T is `0.000684931506849315`. American FD delta/gamma/theta: `0.5136419199091768` / `0.1523678219693681` / `-53.51014069946035`. American vega/rho from documented bump-and-reprice: `4.1743599996513225` / `0.5511642751754309`. Independent American spot/vol/rate bumps match those delta/gamma/vega/rho signs and values within recorded test tolerances. Deep ITM American put remains at least the same-date QuantLib European put. Discrete `$1` dividend on 2026-12-16 lowered the American call. Scenario remaining-schedule drops a dividend whose ex-time is after cutoff and before the 60 s target. Near-zero IV `0.0001` prices on both engines. 0DTE American raised `QuantLib American 0DTE/intraday remaining time is unsupported`.

### Cumulative / pipeline measurements

Weighted freeze→forecast→price, 32 bars, one contract: 45 forecasts, 45 unweighted scenarios, full-batch price `61.58 ms`, owner enqueue+bus `2.95 ms`, RSS `1097.67 MB`, theoretical mark `1.5312368840120636`. Kronos-mini MPS + Chronos-2 MPS. Structural mark and direct Chronos observed-mid remain separate.

`scripts/benchmark_pricing_pipeline.py`, 8-contract refresh, 2 s handoff and publication gate, scenario NPV without per-scenario Greek bumps; base mark still computes Greeks:

| Context | Forecast batch | Forecast completed/stale | Pricing n / stale | Pricing p50 | RSS |
|---|---|---|---|---|---|
| 32 | 420.06 ms | 8 / 0 | 8 / 0 | 115.25 ms | 1045 MB |
| 256 | 670.77 ms | 8 / 0 | 2 / 6 | 542.86 ms | 1047 MB |

256-bar 8-contract full scenario pricing did **not** keep all contracts inside the 2 s handoff/publication gate. That is a measured capacity limit, not a certification. Proposed architecture latency targets remain unmeasured as targets. These numbers are this submission’s local measurement, not a capacity claim.

### Validation commands

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing pytest -q
PYTHONUNBUFFERED=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast --extra pricing python -u scripts/benchmark_pricing_pipeline.py
uv run --locked python scripts/scan.py
```

Observed:

```text
uv lock --check --python 3.12.13
# lock valid; 102 packages
uv run --locked --extra storage --extra forecast --extra pricing pytest -q
# 276 passed, 11 skipped (9 weighted + 2 live R2)
weighted local suite including operational replay and freeze→forecast→price
# 285 passed, 2 skipped (live R2)
index and reachable history scan passed
defaults: pricing.enabled=false, risk_free_rate=null, forecasting.enabled=false, orders/live/real persistence off
```

### CI follow-up

PR #13 head `de87116` failed GitHub Actions `validate` on Linux: `test_router_fail_closed_without_rate_or_dividends` compared `contract_theoretical_price` to a float-roundtripped `theoretical_price * 100`. Persisted contract money is now Decimal multiplier scaling of the persisted per-share mark. Follow-up local offline suite: 276 passed, 11 skipped.

Independent Phase 5 acceptance is requested. This implementation is not that review. G1, real-data accuracy, real persistence, live trading, and Phase 6 remain deferred.

## December 15, 2026 — Phase 4 merged; Phase 5 pricing/scenario plan submitted

**Owner authorization:** accept independent Phase 4 review [PR #10 comment 7759080889](https://github.com/heyronith/options/pull/10#issuecomment-7759080889); merge PR #10 at exact accepted head `0e313a0ca3f67bcd2d233dc69931f8c5ef333c09`; mark Phase 4 synthetic engineering complete; prepare the Phase 5 OpenGreeks / QuantLib / pricing / Greeks / joint-scenario plan; incorporate review carry-forwards; preserve cumulative integration validation; submit the Phase 5 plan for independent review **before** implementation. **G1 and real-data accuracy remain deferred. No real-data persistence or live trading.**

### Phase 4 close

PR #10 merged at `0c5061892d904e05c5f1ef1ac47af59208c15195`. The merge parents are `08ca119` and accepted head `0e313a0`. Independent review accepted scoped Phase 4 synthetic engineering (4A–4K) and recommended owner-authorized merge. Kronos-mini MPS + Chronos-2 MPS remains the provisional feasible operational baseline, not a globally optimal or predictive claim. Larger retained research challengers stay local. Defaults remain Kronos-mini / Chronos-2 and `forecasting.enabled=false`.

Carry-forwards from the accepted review, binding before pricing consumers:

- version inference policy, including requested max path length; do not mix single-horizon and 15-step identities
- evaluate the operational multi-horizon path with the identical policy on committed replay
- treat a request as complete only after every expected forecast record is present
- keep original compute provenance separate from reuse/publication
- real use later needs paired as-of timestamps and fresh owner health
- measure full pipeline/admission under load; Phase 4 `n=8` is not capacity certification

### Phase 5 plan

This branch is **plan only**. [PHASE5_PLAN.md](PHASE5_PLAN.md) is submitted for independent review. No OpenGreeks/QuantLib install, lock change, or pricing implementation.

Read-only public-source check (2026-12-15):

- OpenGreeks PyPI `0.2.0`, MIT, Python `>=3.9`, ARM64 wheel `opengreeks-0.2.0-cp39-abi3-macosx_11_0_arm64.whl` SHA-256 `7379af064ace12513a9a945ea8757e5a2fe231f6b77abf175994f2353a457b8e`. European Black-76 / BS / BSM only. Source HEAD observed `844f3175cf72ef228ae880cc86e936344161339b`. Vendor speed/parity claims are not local measurements.
- QuantLib Python PyPI `1.44`, BSD-3-Clause, tag `v1.44` commit `ab4cb476d35f7275834bc05b47d1324403d1823b`, ARM64 wheel `quantlib-1.44-cp39-abi3-macosx_11_0_arm64.whl` SHA-256 `202a97b6363718d4dcb6b0e5727a9f6c309ddeafb1a1d02f3e1d30060f187da3`. Evaluation date is date-level. Intraday remaining-time fidelity is unverified. Pricing must stay off the quote/order hot path.

### Plan-branch validation

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast pytest -q
uv run --locked python scripts/scan.py
```

Observed:

```text
uv lock --check --python 3.12.13
# lock valid
uv run --locked --extra storage --extra forecast pytest -q
# 259 passed, 10 skipped (8 local-weight tests + 2 live R2)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
# defaults: forecasting.enabled=false, Kronos-mini, chronos-2, orders/live/real persistence off
```

No OpenGreeks or QuantLib install. No Phase 5 implementation. Independent review is required before merge of this plan PR.

## December 15, 2026 — Phase 4 operational selection submitted for final acceptance

**Owner authorization:** accept expanded candidate compatibility and 4H–4J benchmark evidence; complete remaining Phase 4 requirements in [PR #10 comment 7758427643](https://github.com/heyronith/options/pull/10#issuecomment-7758427643). Evaluate single-pass multi-horizon inference and underlying-forecast reuse. Benchmark only Kronos-base MPS + Chronos-3 Large CPU, Kronos-base MPS + Chronos-3 Base CPU, and Kronos-base MPS + Chronos-2 MPS. After provisional selection, delete unused/disqualified weights, redundant caches and temporary benchmark files. Submit for final Phase 4 acceptance. **G1 remains deferred. No real-data persistence, live trading, or Phase 5.**

Independent review accepted 4A–4J engineering/feasibility evidence at `e59f82f` and held final 4K until end-to-end publication was measured against the existing `request_max_age_ms=2000` gate. This revision does not repeat the full candidate matrix. Defaults remain Kronos-mini / Chronos-2 and `forecasting.enabled=false`. PR #10 is not merged.

### Implementation

- Optional `kronos_device` / `chronos_device` inherit `inference_device`. Mixed MPS/CPU pairing is explicit. Requested MPS still fails closed; there is no silent fallback.
- Kronos and Chronos now run one max-horizon prediction (`prediction_length=15` for the 900 s grid) and extract the five exact horizon steps. Extracted timestamps must match each horizon grid. Quantile order is checked.
- The worker reuses one Kronos underlying pass across option contracts that share the same as-of candle key. Reused outputs keep the same predicted points and rebind identity/digest to the current contract.
- Generated timestamps are stamped at actual completion. The previously defective publication-fault test now publishes a successful baseline batch, interleaves an owner health change before registry commit, and asserts the publication attempt is rejected.
- Single-horizon adapter `forecast()` remains available for replay/HOLD tests and still uses that horizon’s own `prediction_length`. The operational worker path is the 15-step extract.

This is the review-requested operational path, not a new architecture and not a change to risk, trading, or data-rights gates.

### Predeclared operational envelope

A pairing is operationally feasible only if warm queued worker jobs publish before the existing 2,000 ms request-age gate, using the default 256-bar context, all five horizons, both IV and premium, and an 8-contract as-of refresh. The gate was not extended. Quality rank is applied only among pairings that meet that envelope. These are synthetic engineering measurements, not predictive accuracy.

Command:

```text
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra forecast python scripts/benchmark_forecast_operational.py
```

Warm repeats: `n=8` after one uncounted warmup. Publication freshness is sampled when the registry first exposes the request digest. Co-resident load. Isolated child-process peak RSS. All loaded weights were `float32`.

| Pairing | Ctx | Single published | Single freshness p50/p95/p99 ms | Single inference p50 ms | 8-contract published | 8-contract freshness p50/p95/p99 ms | Isolated peak RSS MB |
|---|---|---|---|---|---|---|---|
| Kronos-base MPS + Chronos-3 Large CPU | 32 | 5/8 | 1871.2 / 1983.9 / 1983.9 (`n=5`) | 1982.4 | 1/8 | 1785.9 / 1785.9 / 1785.9 (`n=1`) | 5050.1 |
| Kronos-base MPS + Chronos-3 Large CPU | 256 | 0/8 | none published | 9557.2 | 0/8 | none published | 5050.1 |
| Kronos-base MPS + Chronos-3 Base CPU | 32 | 8/8 | 1443.0 / 1597.4 / 1597.4 (`n=8`) | 1438.3 | 3/8 | 1577.3 / 1943.9 / 1943.9 (`n=3`) | 3406.5 |
| Kronos-base MPS + Chronos-3 Base CPU | 256 | 0/8 | none published | 6127.5 | 0/8 | none published | 3406.5 |
| Kronos-base MPS + Chronos-2 MPS | 32 | 8/8 | 769.6 / 1145.5 / 1145.5 (`n=8`) | 757.9 | 8/8 | 1079.1 / 1233.6 / 1233.6 (`n=8`) | 1342.8 |
| Kronos-base MPS + Chronos-2 MPS | 256 | 0/8 | none published | 5156.5 | 0/8 | none published | 1342.8 |
| Fallback Kronos-mini MPS + Chronos-2 MPS | 32 | 8/8 | 108.9 / 113.0 / 113.0 (`n=8`) | 104.6 | 8/8 | 293.4 / 422.7 / 422.7 (`n=8`) | 1058.8 |
| Fallback Kronos-mini MPS + Chronos-2 MPS | 256 | 8/8 | 421.5 / 557.0 / 557.0 (`n=8`) | 379.8 | 8/8 | 698.5 / 917.4 / 917.4 (`n=8`) | 1058.8 |

Queue wait on successful single-contract jobs stayed well under 1 ms at p50. Failed 256-bar Kronos-base jobs completed inference and were then stale-fenced by the 2 s publication gate; dropped queue coverage was `0`. Underlying reuse fired on shared as-of 8-contract refreshes (`7` reuses after the first contract). Reused Kronos points were consistent across contracts. Single-contract throughput on published jobs: Large 32-bar `0.54` /s, Base 32-bar `0.74` /s, Chronos-2 32-bar `1.23` /s, mini 256-bar `2.38` /s.

Disk remained above the 1 GiB reserve during the isolated runs. Benchmark start/end free space: `64347287552` / `60658434048` bytes. Gitignored evidence: `artifacts/forecast_phase4_operational_benchmark.json`. The earlier 4J matrix was not rerun.

### Provisional selection

Quality priors Kronos-base and Chronos-3 Large/Base cannot meet the default 256-bar, 2 s publication envelope even after single-pass multi-horizon inference. Kronos-base MPS + Chronos-2 MPS meets 32-bar single and 8-contract publication, then fails 256-bar publication. Those larger pairings remain offline research challengers. They are not labeled predictively superior.

The only measured pairing that meets the predeclared default-context envelope is **Kronos-mini MPS + Chronos-2 MPS**. That matches the committed defaults. `forecasting.enabled` stays `false`. No default-model change is proposed.

### Cleanup

Owner-authorized deletion after selection removed unused/disqualified local weights and temporary child-benchmark files:

- deleted `models/kronos-small` `98991258` bytes
- deleted `models/chronos-3-small` `311353095` bytes
- deleted `models/chronos-3-large` `3015080768` bytes
- deleted `artifacts/tmp_operational` `24175` bytes

Recovered weight/temporary bytes: `3425449296`. `models/` went from `5307611678` to `1882186557` bytes. Observed free space after deletion: `64086577152` bytes. No project Hugging Face hub cache for these candidates was present to remove. Retained local weights: Kronos-mini, Tokenizer-2k, Chronos-2, plus research-challenger Kronos-base, Tokenizer-base and Chronos-3 Base. Revision pins and SHA-256 checksums remain in `config/forecast_pins.yaml`. Missing deleted candidates fail closed on load.

### Validation commands and observed results

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast pytest -q
# 259 passed, 10 skipped (8 local-weight tests + 2 live R2)
OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast pytest -q
# 267 passed, 2 skipped (live R2; not re-run)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Weighted tests still cover default Kronos-mini / Chronos-2 inference, reconstructed replay, cumulative freeze → worker publication, and single-pass multi-horizon timestamp/quantile checks.

### Limitations

- Synthetic engineering validation only.
- Chronos-3 remains fail-closed on MPS because of float64.
- Kronos-base 15-step 256-bar jobs exceed the 2 s publication gate on this Mac.
- Inference percentile `n` includes the warmup job still present in the worker deque.
- G1 unresolved; no real persistence; no live trading; no Phase 5.
- Independent review is required before merge. This record is not that review.

## December 15, 2026 — Remaining PR #10 HOLD fences and Phase 4H–4K submitted

**Owner authorization:** accept the amended Phase 4 plan ([PR #11 comment 7757793532](https://github.com/heyronith/options/pull/11#issuecomment-7757793532)); merge PR #11; resolve remaining PR #10 safeguards ([comment 7757793005](https://github.com/heyronith/options/pull/10#issuecomment-7757793005)) before extending implementation; complete 4H–4K including comparative benchmarking and provisional model selection. **G1 remains deferred. No real-data persistence, live trading, or Phase 5.**

PR #11 merged at `08ca119`. `origin/main` was merged into `phase-04-forecast-impl` without overwriting the accepted amendment plan. PR #10 remains open and is **not** independently accepted. `forecasting.enabled` stays `false`. Defaults stay Kronos-mini / Chronos-2 until a later selection review.

### Remaining HOLD corrections

1. **Shared health/registry authority.** Owner health publication and registry invalidation share one lock. Same-epoch conflicting continuity state is rejected. Shutdown and clock/revision/generation changes clear published results. Registry get/snapshot consult current owner health. Requests carry `health_epoch`. The worker no longer observes a stale snapshot into the registry. Deterministic tests cover fault/revision after a successful result with no next job, and fault during publication.
2. **Reconstructed freeze lineage.** Replay freeze selects committed candles by the frame’s exact `candle_refs` sequence/revision/digest/run/domain. Mixed runs and competing revisions fail closed. Expiration uses reconstructed as-of contract terms / `decision_end_ns`. Caller expiration cannot override those terms. Live and reconstructed Kronos/Chronos outputs match on all five horizons for the same synthetic input. Chronos replay uses trusted synthetic fixture series joined to the reconstructed candles; stored IV is not claimed.
3. **Trusted fixture construction and remaining fences.** Series points are built by `trusted_synthetic_fixture_series` and bound to run/contract. Freeze/enqueue reject unbound or relabeled series. `available_ns >= timestamp_ns`. Candle generation must match request generation. Expiration is rejected at equality. Same-id conflicts compare mean/median/quantile distributions. Worker close remains bounded.

### 4H pins, download, hashes

Owner-authorized explicit download, sequential, with disk preflight including a 512 MiB overhead budget and the 1 GiB reserve:

```text
OPTIONSBETA_FORECAST_DOWNLOAD=1 uv run --locked --extra forecast python scripts/download_forecast_weights.py --authorize-download --candidates kronos-small,kronos-base,kronos-tokenizer-base,chronos-3-small,chronos-3-base,chronos-3-large
```

Free space before download: `9600110592` bytes. After all six snapshots: about `3.62` GiB, still above the 1 GiB reserve. Hugging Face local-dir download caches were removed after hash recording. Candidate weights remain local. No text extra was installed. `chronos.chronos3.text` exists in the base package; inference always passes `text=None`.

| Artifact | Revision | `model.safetensors` SHA-256 | Bytes |
|---|---|---|---|
| Kronos-small | `901c26c1332695a2a8f243eb2f37243a37bea320` | `b082dfcbd8e8c142a725c8bbb99781802f38fec81210e13479effb32b3c3e020` | 98,980,656 |
| Kronos-base | `2b554741eca47781b64468546e77fef3e85130e6` | `abff193acab6db1a0368e9773e75799d11403b6d054ee6d5f0a11aeabc5f4b83` | 409,264,008 |
| Tokenizer-base | `0e0117387f39004a9016484a186a908917e22426` | `59d85f6af76a2c3b8240ea06cb21db4213b4eeca053f246b23e29cf832fc6bee` | 15,842,368 |
| chronos-3-small | `807c03969daac1d7048aa2af2b7dadcee11d4747` | `db823149c223b1c164acac77a93ad1878589a5ba95d89d74ca56c6f2e97dd6d4` | 311,325,628 |
| chronos-3-base | `82143e8cca0640097599f53020829e66423e1f20` | `ff8ec0605f8fa6114fa8b9a379a016babb547c7dada91c007ac9bea7643a8ccc` | 946,782,092 |
| chronos-3-large | `7145d9f8c5e26d06b13dd03a26cb3276e22be9f6` | `a99ca9fd8fa07d3ad629a41cd4b462db98ba8142e3514820bb35621f3c1a580a` | 3,015,053,300 |

Gitignored `models/` measured `5307611678` bytes after download. Offline load uses `local_files_only=True` and fail-closed hash checks.

### 4I adapters

Kronos-mini/small/base and Chronos-2 / Chronos-3 Small/Base/Large reuse the HOLD fences. Chronos-3 uses `cross_learning=False` and `text=None`. Returned length, `item_id`, timestamps, finite nonnegative values, and quantile order are checked. Config still defaults to Kronos-mini / chronos-2. Unknown names such as Kronos-large remain rejected.

CPU smoke produced finite aligned outputs for every candidate. MPS smoke succeeded for Kronos-mini/small/base and Chronos-2. Every Chronos-3 size failed closed on MPS: `TypeError: Cannot convert a MPS Tensor to float64 dtype as the MPS framework doesn't support float64`. That is recorded unavailability. There is no silent CPU fallback and no vendor float64 patch.

### 4J comparative benchmark

Synthetic only. Not predictive accuracy. Sequential load, fixed seed `7`, default sample settings unless the staged Kronos sweep says otherwise. Contexts: 32 and 256. 512 M1 bars cannot fit in one 09:30–16:00 regular session, so lookback 512 is recorded unavailable rather than fabricated.

Warm repeats: `n=20` for every completed candidate path. p99 is therefore limited by those 20 samples.

Command:

```text
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra forecast python scripts/benchmark_forecast_candidates.py
```

Observed 60-second warm path, synthetic engineering only:

| Candidate | Device | Ctx | Cold ms | Warm p50 / p95 / p99 ms | Isolated peak RSS MB |
|---|---|---|---|---|---|
| Kronos-mini | CPU | 32 | 258.1 | 21.2 / 21.9 / 23.5 | 320.2 |
| Kronos-small | CPU | 32 | 478.7 | 43.7 / 48.8 / 50.5 | 479.2 |
| Kronos-base | CPU | 32 | 1713.8 | 136.3 / 159.9 / 175.3 | 1072.5 |
| Chronos-2 IV | CPU | 32 | 2338.4 | 46.6 / 51.2 / 52.7 | 871.0 |
| Chronos-3 Small IV | CPU | 32 | 508.8 | 79.0 / 90.5 / 93.2 | 1286.1 |
| Chronos-3 Base IV | CPU | 32 | 1423.7 | 244.6 / 269.0 / 311.3 | 2381.2 |
| Chronos-3 Large IV | CPU | 32 | 9865.9 | 705.8 / 1652.2 / 5435.6 | 5001.5 |
| Kronos-mini | MPS | 32 | 350.0 | 14.6 / 18.4 / 19.9 | 456.7 |
| Kronos-small | MPS | 32 | 532.2 | 18.1 / 19.6 / 21.5 | 612.3 |
| Kronos-base | MPS | 32 | 2108.5 | 39.4 / 46.3 / 47.3 | 1205.9 |
| Chronos-2 IV | MPS | 32 | 685.5 | 15.0 / 17.4 / 19.5 | 998.6 |
| Chronos-3 Small/Base/Large | MPS | 32/256 | — | unavailable: MPS float64 | load RSS only |
| Kronos-mini | CPU | 256 | 328.2 | 129.3 / 141.4 / 143.1 | 370.6 |
| Kronos-small | CPU | 256 | 665.2 | 343.5 / 377.7 / 402.5 | 494.1 |
| Kronos-base | CPU | 256 | 2198.7 | 936.8 / 1039.4 / 1113.1 | 1074.4 |
| Chronos-2 IV | CPU | 256 | 483.3 | 44.8 / 48.5 / 49.7 | 863.6 |
| Chronos-3 Small IV | CPU | 256 | 443.0 | 114.8 / 139.8 / 144.7 | 1287.1 |
| Chronos-3 Base IV | CPU | 256 | 1623.7 | 379.8 / 441.2 / 619.9 | 3110.1 |
| Chronos-3 Large IV | CPU | 256 | 18978.0 | 1229.2 / 3176.1 / 5109.2 | 4867.1 |
| Kronos-mini | MPS | 256 | 248.0 | 41.1 / 52.7 / 53.9 | 457.8 |
| Kronos-small | MPS | 256 | 725.8 | 134.3 / 225.2 / 302.5 | 614.2 |
| Kronos-base | MPS | 256 | 1988.0 | 475.8 / 945.5 / 1042.1 | 1207.2 |
| Chronos-2 IV | MPS | 256 | 653.4 | 18.0 / 19.3 / 20.9 | 998.2 |

Five-horizon IV job throughput on ctx32 CPU: Chronos-2 `18.65` /s, Chronos-3 Small `12.45` /s, Base `4.88` /s, Large `1.38` /s. MPS allocated memory after a successful 32-bar path: Kronos-mini `30.98` MB current / `185.80` MB driver; Kronos-base `408.45` / `566.27`; Chronos-2 driver `469.44`.

Full underlying+IV+premium refresh, 32-bar, five horizons, 45 forecasts:

| Pair | Device | Elapsed ms | Throughput /s |
|---|---|---|---|
| Kronos-mini + Chronos-2 | CPU | 1101.4 | 40.86 |
| Kronos-small + Chronos-3 Base | CPU | 3788.8 | 11.88 |
| Kronos-base + Chronos-3 Large | CPU | 21706.2 | 2.07 |
| Kronos-mini + Chronos-2 | MPS | 868.9 | 51.79 |
| Kronos-small + Chronos-3 Base | MPS | unavailable | Chronos-3 MPS float64 |
| Kronos-base + Chronos-3 Large | MPS | unavailable | Chronos-3 MPS float64 |

The combined CPU large refresh peaked at `6370.5` MB process RSS. Isolated large CPU load/forecast RSS was `4867`–`5001` MB. All completed jobs stayed inside the existing `inference_timeout_ms=120000` envelope. Disk at benchmark start/end: `2411958272` / `2362368000` bytes, above the 1 GiB reserve. A prior large-model smoke briefly pushed free space under the reserve via swap; later loads waited for the reserve to recover rather than bypassing the gate.

Staged Kronos sweep, not a full factorial and not a quality ranking: `T` in `{0.6,0.8,1.0}`, `top_p` in `{0.8,0.9,1.0}`, `sample_count` in `{1,4,8,16}`, seed 7, 32-bar, 60-second horizon. All 8 stages completed on CPU and MPS for mini/small/base. Latency generally rose with `sample_count`. Synthetic sample paths are not used as accuracy evidence.

### 4K provisional selection

Published general-TS skill ranks Chronos-3 Large `53.5` vs Base `53.1`, a near tie, and those scores are not IV/premium accuracy. Kronos paper scaling prefers base over small; mini is absent from that table.

Feasible after measured envelope:

- Underlying: Kronos-base ran on CPU and MPS, including 256-bar context. Provisional underlying candidate: **Kronos-base**. Kronos-small and Kronos-mini remain measured fallbacks.
- IV/premium on MPS: only Chronos-2 produced forecasts. Chronos-3 is fail-closed on this Mac’s MPS path.
- IV/premium on CPU: Large, Base, and Small all ran. Because Large vs Base is a published near tie, this is a Pareto choice rather than an automatic largest-model pick. Provisional CPU candidates: **Chronos-3 Base** if CPU-only IV/premium is later accepted; **Chronos-3 Large** remains the slower published-prior alternative; **Chronos-2** remains the MPS-feasible fallback.

Defaults are unchanged pending independent selection review: `kronos_model=Kronos-mini`, `chronos_model=chronos-2`, `forecasting.enabled=false`. No real-data accuracy, calibration, or edge claim.

### Validation commands and observed results

```text
uv lock --check --python 3.12.13
uv run --locked --extra storage --extra forecast pytest -q
# 257 passed, 9 skipped (7 local-weight tests + 2 live R2)
OPTIONSBETA_FORECAST_WEIGHTS=1 uv run --locked --extra storage --extra forecast pytest -q
# 264 passed, 2 skipped (live R2; not re-run)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

The weighted suite includes reconstructed live/replay Kronos and Chronos outputs on all five horizons, default Kronos-mini/Chronos-2 inference, and the cumulative runtime freeze → worker path.

### Limitations

- Synthetic engineering validation only.
- Chronos-3 cannot currently infer on MPS in `chronos-forecasting==3.0.0` because a text-frame helper casts to float64.
- 512-bar M1 lookback is outside one regular session.
- Isolated RSS and sequential-benchmark process-peak RSS are reported separately.
- G1 unresolved; no real persistence; no live trading; no Phase 5.
- Independent review is required before merge. This record is not that review.

## December 15, 2026 — Phase 4 quality-first amendment plan submitted

**Owner authorization:** amend Phase 4 to prioritize forecasting quality over unnecessarily minimizing resource consumption; verify official docs/benchmarks/licenses/compatibility; later benchmark Kronos-mini/small/base and Chronos-2 plus Chronos-3 Small/Base/Large on CPU and MPS; submit the amended plan for independent review **before** implementing the expanded benchmark. **G1 remains deferred. No real-data persistence, live trading, or Phase 5.**

This PR is **plan only**. [PHASE4_PLAN.md](PHASE4_PLAN.md) is the amended plan. No Kronos-small/base, Tokenizer-base, or Chronos-3 weights were downloaded. No expanded inference was run. `forecasting.enabled` stays `false`.

PR #10 HOLD corrections are a separate implementation revision at `5f680ce` and are not merged by this plan.

### Read-only public-source check (2026-12-15)

- Kronos source `67b630e67f6a18c9e9be918d9b4337c960db1e9a`, MIT. Cards: mini 4.1M/context 2048/Tokenizer-2k; small 24.7M/512/Tokenizer-base; base 102.3M/512/Tokenizer-base; large unpublished.
- HF revisions: Kronos-small `901c26c1332695a2a8f243eb2f37243a37bea320`; Kronos-base `2b554741eca47781b64468546e77fef3e85130e6`; Tokenizer-base `0e0117387f39004a9016484a186a908917e22426`.
- HEAD `model.safetensors` sizes: small `98980656`; base `409264008`; tokenizer-base `15842368`.
- Paper [arXiv 2508.02739](https://arxiv.org/abs/2508.02739) evaluates small/base/large, not mini. Table 2 Kronos-small price RankIC `0.0254`. Paper sampling notes: forecasting prefers lower `T`; more samples help IC/RankIC at extra cost. Independent issue #354 reports mini daily AAPL worse than persistence. None of these are this engine’s M1 task.
- `chronos-forecasting==3.0.0` already installed. Local inspect: `Chronos3Pipeline.predict_df` exists, `cross_learning` default True, optional `text=`. Text extra not installed.
- Chronos-3 cards: Small 156M/311MB; Base 473M/947MB, GPU required; Large 1.5B/3.02GB, GPU required. Apache-2.0. Published skill vs Seasonal Naive: Large 53.5/56.9/48.5, Base 53.1/56.4/48.4, Small 52.6/55.9/48.1, Chronos-2 47.3/51.5/44.4. These are general TS scores, not IV/premium accuracy.
- HF revisions: chronos-3-small `807c03969daac1d7048aa2af2b7dadcee11d4747`; base `82143e8cca0640097599f53020829e66423e1f20`; large `7145d9f8c5e26d06b13dd03a26cb3276e22be9f6`. HEAD sizes `311325628` / `946782092` / `3015053300`.
- Host: M4, 24 GB, arm64. Observed free space `9842892800` bytes during research. Additional candidate safetensors ≈ 4.80 GB. 1 GiB reserve must be rechecked at any later authorized download.
- MPS for Kronos-small/base and all Chronos-3 sizes is unverified. Official Chronos-3 Base/Large GPU guidance is not MPS evidence.

Provisional quality priors, unpublished until measured: underlying Kronos-base then small then mini; IV/premium Chronos-3 Large then Base then Small then Chronos-2, stepping down if a size cannot run. Defaults remain Kronos-mini / Chronos-2.

### Plan-branch validation

```text
uv lock --check --python 3.12.13
# lock valid
uv run --locked --extra storage pytest -q
# 227 passed, 2 skipped (live R2; not re-run)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

`main` after PR #9 does not yet contain the Phase 4 implementation lock/extra. Forecast-enabled tests remain on PR #10. This plan PR does not install or download expanded models.

### Proposed architecture delta

Keep the same tap/worker/registry isolation. After amendment ACCEPT, allow sequential evaluation of additional pinned Kronos/Chronos-3 candidates. Do not add a runtime LLM or Chronos-3 text path. Architecture file updates wait for ACCEPT.

## December 15, 2026 — PR #8 merged; Phase 4 plan submitted

**Owner-authorized merge of PR #8** at independently accepted head `371a30fa599fac2d71db8f5d76eaf6a0e47f2c9e` (independent ACCEPT [comment 7756032594](https://github.com/heyronith/options/pull/8#issuecomment-7756032594)). Merge commit `71c07527fdf17fcc5f9bfd690158089d564c63c9`. Local `main` is at `71c0752`.

**Owner sequencing amendment:** defer **3E** and **3F-real** until licensing is resolved; **stop further G1 investigation for now**. G1 remains unsatisfied. Real persistence and live trading stay disabled. Phase 4 may proceed on synthetic engineering data; real-data accuracy evaluation is deferred until permitted data exists.

**This PR is plan only.** [PHASE4_PLAN.md](PHASE4_PLAN.md) is submitted for independent review. No Kronos/Chronos implementation, no weight download, no torch/chronos lock change, no forecasting enablement.

### Post-merge local validation on `main` (`71c0752`)

```text
uv run --locked --extra storage pytest -q
# 227 passed, 2 skipped (live; not re-run)
uv lock --check --python 3.12.13
# lock valid
uv run --locked python scripts/scan.py
# index and reachable history scan passed
# defaults: offline_replay, mock broker, storage.enabled=false,
# allow_real_market_persistence=false, r2.enabled=false, orders/live off
```

GitHub Actions does not run on `main` pushes (workflow is `phase-*` and PRs to `main`). PR #8 head `371a30f` CI was green before merge.

### Read-only public-source check for the Phase 4 plan (2026-12-15)

No packages installed and no weights downloaded. Observed:

- Kronos `master` `67b630e67f6a18c9e9be918d9b4337c960db1e9a`; Kronos-mini `f4e68697…`; Tokenizer-2k `26966d00…`
- `chronos-forecasting` 3.0.0 (`v3.0.0` `e92ce1f306e69c4a2f734057178dc33b7d11e218`) still exports `Chronos2Pipeline`; README recommends Chronos-3, which is out of V1 scope
- `amazon/chronos-2` HF SHA `29ec3766d36d6f73f0696f85560a422f50e8498c`
- torch 2.15.0 current on PyPI; local lock still has no numpy/pandas/torch

Combined lock compatibility, MPS, and local inference remain unverified until an implementation PR after plan ACCEPT.

### Plan-branch validation (`phase-04-forecast-plan`)

Docs-only change. Cumulative offline suite rerun:

```text
uv lock --check --python 3.12.13
# lock valid
uv run --locked --extra storage pytest -q
# 227 passed, 2 skipped (live; not re-run)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
# defaults: offline_replay, mock broker, storage/r2 disabled, orders/live off
# forecasting models remain Kronos-mini / chronos-2
```

## December 15, 2026 — PR #8 final narrow corrections (comment 7755956082)

**Two narrow residuals** from [comment 7755956082](https://github.com/heyronith/options/pull/8#issuecomment-7755956082). No live Cloudflare rerun. Submitted for final 3F-synthetic acceptance. G1 licensing still unresolved. No Phase 4.

| # | Residual | Fix |
|---|---|---|
| 1 | `BotoConfig(retries={'max_attempts': 1})` allows one retry after the initial call | `retries={'total_max_attempts': 1, 'mode': 'standard'}`; regression asserts effective client config |
| 2 | Row cap checked after full Parquet decode | Footer `metadata.num_rows` vs remaining cap **before** `.read()` / `to_pylist` on selected DuckDB and replay paths |

Stable `.local/r2_usage_ledger.json` retained bytes are raised to a **1 MiB** floor so allocation conservatively covers pre-ledger synthetic objects (documented live puts summed under that bound). Ledger Class A/B/`bytes_put` are **reservations for fail-closed gating, not Cloudflare billing**.

### Validation

```text
uv run --locked --extra storage pytest tests/test_r2_publisher_offline.py tests/test_r2_client_prep.py -q
# 19 passed
uv run --locked --extra storage pytest -q
# 227 passed, 2 skipped (live; not re-run)
uv lock --check --python 3.12.13
# lock valid
uv run --locked python scripts/scan.py
# index and reachable history scan passed
# config defaults: offline_replay, mock broker, storage/r2 disabled, orders/live off
```

GitHub Actions on the new head is the cumulative CI check. Full decoded-byte/memory capacity and scalable direct remote range scans remain production-real readiness items, not 3F-synthetic scope.

## December 15, 2026 — PR #8 remaining safeguards (comment 7755798521)

**Cumulative live evidence accepted.** Remaining HOLD items from [comment 7755798521](https://github.com/heyronith/options/pull/8#issuecomment-7755798521) addressed with no architectural expansion. Owner storage authorization noted; **G1 licensing still outstanding**. No real market data / Phase 4.

| # | Safeguard | Fix |
|---|---|---|
| 1 | HEAD load then later CAS etag reread | One coherent HEAD body+etag snapshot for load and CAS; conditional first HEAD create; exclusive publisher lock across publish/orphan cleanup; stale CAS rejected |
| 2 | Budget charged after SDK put; process-reset ledger | Durable reserve **before** each network attempt; failed attempts counted; ledger RMW serialized; live tests use stable `.local/r2_usage_ledger.json`; retained `bytes_put` survives month rollover |
| 3 | Unverified spill + unbounded in-memory reads | Spill/materialize route removed; rights+path checks on selected reads; sequential Arrow aggregation with `max_rows` on DuckDB bounds and replay |

### Validation

```text
uv run --locked --extra storage pytest -q
# 224 passed, 2 skipped (live)
OPTIONSBETA_R2_LIVE=1 uv run --locked --extra storage pytest tests/test_r2_synthetic_live.py -q
# 2 passed (one final live run)
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

This-run live evidence (no secrets): synth ≈89 KB put / 14 A / 270 B; cumulative 41 rows, loop p95 ≈1.71 ms. Persistent ledger after the live run: 320,977 retained bytes, 40 A / 794 B (not a provider bill). `storage.r2.enabled` remains false.

## December 15, 2026 — PR #8 residual close-out (comment 7755055333)

**HOLD residuals addressed** on [PR #8](https://github.com/heyronith/options/pull/8) per [comment 7755055333](https://github.com/heyronith/options/pull/8#issuecomment-7755055333). Connectivity already accepted; no credential changes. G1 pending; no real market data / Phase 4.

| # | Residual | Fix |
|---|---|---|
| 1 | Full-corpus materialize before DuckDB | Manifest-selected verified `get_bytes` → in-memory Arrow/DuckDB; spill only after checksum; run-scoped selection |
| 2 | HEAD digest ignored; no CAS; batch-only dedup; live `orphan_keys` empty | HEAD key↔sha256↔body verify; HEAD `IfMatch` CAS; partial-overlap row identity dedup; bounded `list_keys` orphan recovery scoped by `run_id` |
| 3 | Process-local budgets; unbounded get; unused pool | Persistent `R2BudgetLedger`; streaming get with `max_bytes`; `ThreadPoolExecutor` for `aput`/`aget`/`ahead`; soft alert / hard fail |
| 4 | Fixture-only live test | Cumulative `MarketRuntime→AnalyticsTap→R2→DuckDB→reconstruct_from_observations` with candles/watermark, durable catalog restart, orphan/duplicate, loop/RSS metrics |

### Validation

```text
uv run --locked --extra storage pytest -q
# 217 passed, 2 skipped (live)
OPTIONSBETA_R2_LIVE=1 uv run --locked --extra storage pytest tests/test_r2_synthetic_live.py -q
# 2 passed
uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Evidence (no secrets): `artifacts/r2_g2_synth_usage.json` (≈75 KB put, 14 A / 240 B, ~\$0), `artifacts/r2_g2_cumulative_metrics.json` (41 rows, loop p50 ≈1.0 ms). `storage.r2.enabled` remains false.

## December 15, 2026 — G2 synthetic R2 implementation (3F-synth)

**Owner authorization:** G2 synthetic R2 authorized with ceilings 2 GB / 50k Class A / 500k Class B / soft $2 / hard $5. G1 remains pending. No real market data, Webull auth, orders, or Phase 4.

**Branch:** `phase-03f-synth-r2` (follows merged PR #7 prep on `main`).

| Component | Status |
|---|---|
| Live `LiveR2Client` (boto3, exact endpoint host, authorized bucket) | Implemented |
| Async uploads (pool executor `aput_bytes`) | Implemented |
| Integrity (sha256 metadata, post-put body verify) + immutable parts | Implemented |
| Manifest-last + HEAD digest/CAS | Implemented (residual close-out) |
| Orphan cleanup (live list) + selected DuckDB + replay | Implemented (residual close-out) |
| Committed YAML `storage.r2.enabled` | Remains **false** |
| Offline unit tests | Green |
| Live + cumulative validation | Green (see residual close-out) |

Credentials never logged. `.env` ignored/untracked. G1 still pending.

## December 15, 2026 — PR #6 merged; G2 synthetic R2 prep (G1 pending)

**Owner-authorized merge** of [PR #6](https://github.com/heyronith/options/pull/6) after ACCEPT [comment 7754480723](https://github.com/heyronith/options/pull/6#issuecomment-7754480723) — head `5683493` → merge `015ceb0`.

| Item | Status |
|---|---|
| 3A–3D | Complete (disabled local synthetic foundation) |
| G1 / 3E | **Pending** — no invented scope; await redacted agreements for extraction |
| G2 / 3F-synth | **Prep only** — Cloudflare step-by-step + offline `ObjectStore`/`FakeObjectStore`; live client fail-closed until owner G2 reply |
| Real persistence / Phase 4 | Not started |

Branch: `phase-03f-synth-r2-prep`. Official R2 pricing rechecked **2026-12-15**. Defaults remain off. No bucket/token creation by the agent; no real market data.

## December 15, 2026 — PR #5 merged: 3A–3D synthetic foundation complete

**Owner-authorized merge** of [PR #5](https://github.com/heyronith/options/pull/5) after independent ACCEPT [comment 7752585397](https://github.com/heyronith/options/pull/5#issuecomment-7752585397).

| Item | Value |
|---|---|
| Exact accepted head | `646ca2e41a8b7d3c18d95363417bdcd2f7e69262` |
| Merge commit on `main` | `4846b3ca8b748f8c0396ffc1c5c22a3ea4960dbc` |
| Bar closed | **Phase 3 synthetic foundation (3A–3D)** — disabled, fixtures-only local storage |
| Not closed | G1 rights, G2 R2, 3E/3F, real persistence, orders, Phase 4 |

### Cumulative Phase 0–3 validation (post-merge `main`)

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
# 208 passed, 1 existing Paho TLS warning
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
# index and reachable history scan passed
# config defaults: storage.enabled=false, allow_real_market_persistence=false, r2.enabled=false, mode=offline_replay
```

### Remaining Phase 3 (blocked on owner)

| Next | Gate | Owner action package |
|---|---|---|
| 3E | G1 | [docs/G1_OWNER_EVIDENCE_PACKAGE.md](docs/G1_OWNER_EVIDENCE_PACKAGE.md) |
| 3F-synth | G2 | [docs/G2_R2_SETUP_PACKAGE.md](docs/G2_R2_SETUP_PACKAGE.md) |
| 3F-real | G1+G2 + per-session Webull auth | Same packages + explicit session approval |

**No Phase 4.** No R2 provisioning, credentials, real collection, or live orders in this update.

## December 15, 2026 — PR #5 residual corrections (comment 7752329460)

**Two narrowly scoped residuals** from [comment 7752329460](https://github.com/heyronith/options/pull/5#issuecomment-7752329460) after ACCEPT of substantive `bb9cb29` fixes. No architecture expansion.

| # | Residual | Fix |
|---|---|---|
| 1 | Flat `termination` masks unclosed run A when closed run B sorts last; invented `close_run` cutoff=1 | `reconstruct_all` requires explicit `run_id`+`clock_domain_id` when multiple groups (reject ambiguous); single-group continuum only; watermark `lost_before` covers all-dropped; `close_run` uses paired runtime clock (never invents cutoff=1) |
| 2 | B3 only asserted any valid frame (baseline satisfied) | Assert exact post-pressure `frame_seq` is valid `PAIRED`; exact missing vs attempted; invalid ⊇ storage-loss seqs; `undrained==0` after `close(wait=True)` |

### Validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
# 208 passed
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
# index and reachable history scan passed
```

Submitted for final synthetic foundation acceptance. No merge/Phase 4 without owner authorization after ACCEPT.

## December 15, 2026 — PR #5 acceptance failures (comment 7751242550)

**HOLD addressed** on [PR #5](https://github.com/heyronith/options/pull/5) per [comment 7751242550](https://github.com/heyronith/options/pull/5#issuecomment-7751242550). Focused corrections only; acceptance criteria not weakened.

| # | Finding | Fix |
|---|---|---|
| 1 | Quote drop → stored valid `NO_PAIR` | Live admission always retained on pairs (`enqueue_status`); frame kind from live pairs; `storage_loss_json` + reconstruct invalidate; B3 asserts valid complete frames before/after pressure |
| 2 | Trailing loss needs in-memory `frames_attempted` | `close_run` watermark (`run_closed`, `attempted_so_far`); per `(run_id, clock_domain)` grouping; byte + item frame reserves; watermark trailing-loss test without caller attempted |
| 3 | Weak clock/no-pair/reconnect oracles | Forced runtime JumpClock fault, omit→`NO_PAIR`, `ConnectionError` reconnect with generation advance; independent `views_equivalent` including candle digests |
| 4 | Value-equal `CaptureOrigin` forge / A2 only REAL | Identity-only origin (`is`); factories bind quality/session; public mint closed; A2 denies REAL + forged origin + relabel |

### Validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
# 206 passed
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

No merge, R2 provisioning, real retention/auth, or Phase 4. Awaiting independent review.

## December 15, 2026 — PR #5 re-review fixes (comment 7751041740)

**HOLD addressed** on [PR #5](https://github.com/heyronith/options/pull/5) per [comment 7751041740](https://github.com/heyronith/options/pull/5#issuecomment-7751041740).

| # | Finding | Fix |
|---|---|---|
| 1 | Decision-frame starvation under queue pressure (CI B3: 0 frames) | Reserved frame slots in `AnalyticsTap`; lost frame sequences + `lost_before_json`; `reconstruct_all` detects missing sequences/intervals; B3 asserts frame before/during/after pressure |
| 2 | Phantom candle lineage / unchanged `sequence=None` | `_seen_candle` advances only after successful enqueue; unchanged refs keep durable sequence; reconstruct validates digest/revision/interval/clock domain from stored rows; dropped enqueue invalidates frame |
| 3 | Weak equivalence / fabricated clock-fault oracle | Stricter `views_equivalent` (gap_id, generations, candles); runtime JumpClock clock-fault + omit paths; gap_id preserved for frames before snapshot clear |
| 4 | Caller-string origins / denylist workaround | `CaptureOrigin` tokens + `source_authority`; denylist removed; synthetic session required for every frame/candle/quote; real runtime denies all persistence |
| 5 | G1/G2 package gaps | G1: derived_use, feeds/source, revocation/review; G2: Dec 8 2026 pricing, projected GB/ops, ceilings |

### Validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
# 204 passed
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

No merge, R2 provisioning, real retention/auth, or Phase 4.

## December 15, 2026 — PR #5: A–C synthetic foundation + G1/G2 owner packages

**Branch:** `phase-03-deferred-correctness-replay` ([PR #5](https://github.com/heyronith/options/pull/5)).  
**Owner authorization:** complete Phase 3 plan with independent-review clarifications [comment 7749939381](https://github.com/heyronith/options/pull/5#issuecomment-7749939381).  
**Charter:** [docs/PHASE3_DEFERRED.md](docs/PHASE3_DEFERRED.md). Superseded residuals addressed in re-review section above.

### Parallel owner packages (no provisioning)

- [docs/G1_OWNER_EVIDENCE_PACKAGE.md](docs/G1_OWNER_EVIDENCE_PACKAGE.md)
- [docs/G2_R2_SETUP_PACKAGE.md](docs/G2_R2_SETUP_PACKAGE.md)

Defaults remain off: `storage.enabled=false`, `allow_real_market_persistence=false`.

## December 15, 2026 — Follow-up PR: deferred correctness + replay (partial)

**Branch:** `phase-03-deferred-correctness-replay` (post scoped merge of PR #4). Charter: [docs/PHASE3_DEFERRED.md](docs/PHASE3_DEFERRED.md).

| Gate | Status |
|---|---|
| A Origin boundary | Authorized capture origins; public `seal_and_register` closed; unauthorized origin rejected |
| B Publisher/worker durability | Same-publisher identity rebuild after post-manifest failure; `PartitionPublishError` preserves committed vs failed identities for tap accounting |
| C Decision-frame replay | Superseded by A–C completion section above |

No R2, real persistence, auth Webull, orders, or Phase 4 in this PR.

## December 15, 2026 — Phase 3 scoped merge (PR #4) + deferred follow-up

**SCOPED ACCEPT and owner-authorized merge of PR #4.** Independent review [comment 7749021035](https://github.com/heyronith/options/pull/4#issuecomment-7749021035) recommends merge as a **disabled synthetic storage development foundation only**, contingent on explicit owner acceptance of reduced scope. Owner authorized that scoped merge. **Full 3A–3D Phase 3 synthetic foundation acceptance remains open.**

### What this merge closes

- Synthetic storage modules (SQLite journal, local Parquet/manifests, AnalyticsTap, DuckDB, replay loader, runtime bridge) land on `main` with **defaults off**: `storage.enabled=false`, `allow_real_market_persistence=false`, R2 disabled, orders/live disabled.
- Useful increments accepted: no owner-loop catalog fsync; partitioned worker publish; payload seals; partial-overlap dedup; fresh-publisher manifest identity rebuild; event-envelope provenance reconstruction; bus isolation stand-ins.

### What this merge does **not** close

Documented in [docs/PHASE3_DEFERRED.md](docs/PHASE3_DEFERRED.md). Summary:

| Gate | Residual |
|---|---|
| Origin boundary | Arbitrary `trusted_synthetic`-labeled mappings still accepted; need actual real→synthetic relabel rejection |
| Worker/publisher durability | Same-publisher stale index after ambiguous post-manifest failure; partition success lost on later raise; tap batch-drop accounting |
| Decision-frame replay | Mandatory pre–Phase 4: identical synthetic snapshots for no-pair/reconnect/clock-fault/changed-candle; candle revision lineage; no invented metadata |

**Do not claim** complete rights-origin enforcement, durable worker accounting, or MarketRuntime snapshot equivalence. Latency samples remain diagnostic only.

### Follow-up

One bounded PR (`phase-03-deferred-correctness-replay`) implements A–C in `docs/PHASE3_DEFERRED.md` before Phase 4. No R2, real persistence, auth Webull, orders, or Phase 4 in that PR without separate authorization.

### Validation at merge head `ea673c2`

CI exact merge green; **194 passed**; storage/risk defaults asserted off. G1 open (`docs/G1_RIGHTS_INVESTIGATION.md`). G2 signup only.

## December 15, 2026 — Phase 3A–3D focused correctness (comment 7747913011)

**HOLD merge addressed on PR #4.** Independent re-review [comment 7747913011](https://github.com/heyronith/options/pull/4#issuecomment-7747913011) required focused correctness fixes (not another broad refactor).

| # | Defect | Fix |
|---|---|---|
| 1 | Partial-overlap rewrite of B; identity index after manifest crash | Dedup novel rows only; rebuild identity from committed manifests on open/retry; crash-between test |
| 2 | Decision-frame / snapshot-equivalence replay incomplete | **Deferred acceptance gate:** current replay is event-envelope export + `ProvenanceAwareEvent` reconstruction; full MarketRuntime snapshot equivalence before Phase 4. Bridge: candle revision/completeness, no history resend, gap_id on reconnect/clock fault |
| 3 | Relabelable PendingCapture; SQLite unbound payload | Frozen `MappingProxyType` material; reject non-synthetic labels; operational journal/state seals bound to kind/payload; catalog flush budgeted before Parquet; per-partition commit/fail counts |

### Deferred synthetic acceptance gate (explicit)

Superseded by scoped merge section above and [docs/PHASE3_DEFERRED.md](docs/PHASE3_DEFERRED.md).

### Validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

Observed: **194 passed**; scan passed. G1 open. No R2/real/auth/orders until owner authorization.

## December 15, 2026 — Phase 3A–3D re-review corrections (comment 7746973637)

**HOLD merge addressed on PR #4.** Independent re-review [comment 7746973637](https://github.com/heyronith/options/pull/4#issuecomment-7746973637) required remaining concrete defects within the existing architecture. Corrections pushed for re-review. No merge, R2, real persistence, auth, orders, or Phase 4.

| # | Defect | Correction |
|---|---|---|
| 1 | Catalog fsync on owner loop; mixed-batch publish; weak integration asserts | `PendingCapture` enqueue only; worker `seal_and_publish_partitioned`; tests assert `published_rows>0`, verified paths, baseline vs enabled p50/p95/p99 |
| 2 | Seal membership without payload bind; DuckDB LIMIT truncation | `allow_persist` recomputes seal from payload on market sinks; `seal_and_register` rejects non-synthetic; DuckDB validates every row before aggregate |
| 3 | Fabricated bridge fields; provenance stripped; candle lookahead | Bridge preserves nullables / source vs reobservation / candles; `ProvenanceAwareEvent`; candle `replay_available_ns >= end_ns` |
| 4 | Cross-batch identity conflict; journal identity; COMMIT→FAILED | Durable identity index; journal exact-identity reconcile + `JournalConflict`; never downgrade COMMITTED |
| 5 | Post-commit budget exceptions; weak free-space | `DurableCommitPressure` after durable commit; projected free-space + WAL headroom; catalog in staging reservation |

### Validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage python scripts/bench_storage_tap.py
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

Observed: **188 passed**; scan passed; probe `disabled`.

| Metric | Value |
|---|---:|
| Integrated publish p50/p95/p99 (n=500) | 18.9 / 30.1 / 37.7 ms |
| MarketRuntime baseline loop p50/p95/p99 | ~0.010 / ~0.017 / ~0.017 ms |
| MarketRuntime enabled loop p50/p95/p99 | ~0.30 / ~0.94 / ~0.94 ms |
| Persisted rows (integration asserts) | 64–97 verified |

G1 remains open.

## December 15, 2026 — Phase 3A–3D review corrections (comment 7746086878)

**HOLD merge addressed on PR #4.** Independent review [comment 7746086878](https://github.com/heyronith/options/pull/4#issuecomment-7746086878) required five targeted completions within the existing architecture. Corrections pushed to `phase-03-synthetic-storage` for re-review. No merge, R2, real persistence, auth, orders, or Phase 4.

| # | Finding | Correction |
|---|---|---|
| 1 | Weak rights / reusable tokens / SQLite bypass / DuckDB unfenced | Removed real-write unlock for 3A–3D; content-bound seals + durable `SyntheticCatalog`; reject real/unknown at every sink/read; typed `OperationalStateKey` only; DuckDB seal validation |
| 2 | Non-idempotent Parquet / no orphan recovery / unverified reads | Stable `batch_content_hash` keys; explicit Arrow schemas; checksum+schema verify; path safety; conflicting-hash reject; `cleanup_orphans`; crash/retry tests |
| 3 | Collapsed provenance / incomplete replay | `ReplayObservation` keeps full provenance; underlying+option+candle load; causality `request≤receipt≤available≤cutoff`; availability order + stable tie-break; bounded bus replay |
| 4 | No MarketRuntime bridge; enqueue-only latency | `RuntimeAnalyticsBridge` + `tests/test_storage_runtime_integration.py`; required `on_batch`; bounded gaps/shutdown; integrated loop + publish latency |
| 5 | Post-write budgets; ambiguous journal | Preventive `_reserve_write` (db+wal+shm); DuckDB `max_temp_directory_size`; durable ack before stand-in side effects; crash/restart journal tests |

### Validation commands and results

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage python scripts/bench_storage_tap.py
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

Observed: **178 passed**, 1 existing Paho TLS warning; scan passed. Integration test printed `integrated_loop_p50_ms≈0.41`, `integrated_loop_p95_ms≈1.25` (synthetic MarketRuntime + bridge + bus + slow worker).

### Latency (synthetic, n=500, local)

| Metric | Value (ms) |
|---|---:|
| baseline p50 / p95 / p99 | 0.000042 / 0.000125 / 0.000334 |
| enqueue-only p50 / p95 / p99 | 0.00275 / 0.004 / 0.0132 |
| integrated publish p50 / p95 / p99 | 13.27 / 16.45 / 16.83 |
| MarketRuntime integrated loop p50 / p95 | ~0.41 / ~1.25 |

Integrated publish = accepted enqueue start → Parquet publish complete (worker path). Loop metric from `tests/test_storage_runtime_integration.py` (measure + bridge + critical bus + slow worker). Not a production certification; synthetic only.

### G1 / non-goals unchanged

G1 remains open (`docs/G1_RIGHTS_INVESTIGATION.md`). No Cloudflare/R2, no real persistence, no authenticated Webull, no orders, no Phase 4, no merge without owner authorization after re-review.

## December 15, 2026 — Phase 3A–3D synthetic foundation implementation

**Implementation PR (synthetic foundation only).** Plan PR #3 merged at `b8a5a82` after acceptance [comment 7744776088](https://github.com/heyronith/options/pull/3#issuecomment-7744776088). Branch `phase-03-synthetic-storage` implements 3A–3D per approved [PHASE3_PLAN.md](PHASE3_PLAN.md).

### Ordered commits

| Subphase | Scope |
|---|---|
| 3A | Rights fence (default-deny), storage budgets, minimal SQLite operational journal |
| 3B | Versioned observation records, local Parquet publisher (`fsync`+atomic rename), commit manifests |
| 3C | `AnalyticsTap` nonblocking owner-loop enqueue; **not** an EventBus subscriber; isolation tests with risk/OMS stand-ins |
| 3D | DuckDB manifest-backed queries, replay loader through existing `EventBus`/`ReplayClock`, latency bench, config defaults, G1 public-docs investigation |

### Validation commands and results (pre-correction head `ca98d91`)

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv sync --extra dev --extra storage --locked
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python -m optionsbeta.market_data.probe
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked --extra storage python scripts/bench_storage_tap.py
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python scripts/scan.py
```

Observed: **177 passed**, 1 existing Paho TLS warning; probe `disabled`; storage defaults `enabled=false`, `allow_real_market_persistence=false`, `r2.enabled=false`; scan passed. Superseded by review-correction section above (178 passed).

### Latency baseline (synthetic tap, n=2000, local) — superseded

Enqueue-only baselines recorded at first submission; see correction section for integrated publish metrics.

### Dependencies

Optional extra `storage`: `pyarrow==21.0.0`, `duckdb==1.3.2` (ARM64 wheels). CI installs `--extra storage`.

### G1 rights (parallel investigation — not cleared)

Public-doc review in [docs/G1_RIGHTS_INVESTIGATION.md](docs/G1_RIGHTS_INVESTIGATION.md). OpenAPI non-display entitlements and ToS IPR language reviewed; **no affirmative retention/derived-use/cloud-archive grant** found. G1 remains open. Fence stays default-deny. No Webull contact. No real persistence.

### Explicitly not done / still gated

- No Cloudflare bucket, API credentials, or R2 network access (signup ≠ G2).
- No authenticated Webull sessions; no real market-data persistence.
- No orders, live trading, or Phase 4.
- Synthetic foundation ≠ real-persistence readiness.

### Next step

Independent re-review of corrected PR #4. Do not merge without owner authorization after review.

## December 15, 2026 — Phase 3 plan amended for review findings 1–5

**Plan only — no Phase 3 implementation or cloud provisioning.** Independent review [comment 7744351599](https://github.com/heyronith/options/pull/3#issuecomment-7744351599) accepted the architecture in principle and required targeted amendments. [PHASE3_PLAN.md](PHASE3_PLAN.md) revised on `phase-03-storage-plan` (`dd78baa`+).

| # | Finding | Plan response |
|---|---|---|
| 1 | EventBus fanout / hot-path coupling | Owner-loop nonblocking `AnalyticsTap` with independent queue + gap accounting; storage not a critical bus subscriber; separate operational journal lane (durable ack, fail-closed, never drop critical); isolation fault tests |
| 2 | Replay / provenance schema | Versioned source/request/receipt/available/cutoff, nullable provider as-of, session/generation/run/clock-domain, exact decimals, terms as-of, candle revision/availability; reobservation retained or loss encoded; replay by `available_ns` + stable tie-break |
| 3 | R2 non-atomic publish | Immutable keys, checksums, schema/footer verify, idempotent commit manifests (no raw globs), single publisher, orphan/duplicate recovery; local `fsync` + atomic rename |
| 4 | Disk / cost pressure | Byte caps for queues/batches/staging/cache/DuckDB spill/SQLite+WAL; free-space reserve; bounded drain; latency baselines; batching + official R2 price estimate before G2; ~$2/mo not a guarantee |
| 5 | Rights fence timing | Default-deny fence from **3A** on all sinks; trusted-synthetic fixture path; G1 docs may proceed now; G2-only synthetic R2 test separated from G1+G2 real persistence; dual completion bars |

Owner priorities recorded: minimal local storage, reliable historical replay, efficient cloud storage, complete isolation from the real-time trading pipeline. Cloudflare status: **account signup only** — no bucket, no API credentials; signup ≠ G2.

Await independent re-review. No implementation, bucket/credential creation, real persistence, orders, or merge until acceptance and explicit owner authorization.

## December 15, 2026 — Phase 3 plan submitted for independent review

**Plan only — no Phase 3 implementation.** After scoped Phase 2 merge (`3bcb4b3`, PR #2), published [PHASE3_PLAN.md](PHASE3_PLAN.md) on branch `phase-03-storage-plan` for independent review. Historical first draft; see amended section above for current plan.

### Plan contents (summary)

- Hybrid architecture: minimal local SQLite (operational) · compressed Parquet · private Cloudflare R2 · DuckDB research queries · async storage off the MarketRuntime hot path (later amended to analytics tap, not EventBus subscriber).
- Cumulative integration testing with Phase 0–2 core engine and Webull observational ingestion required on every Phase 3 PR.
- Subphases 3A–3D synthetic-only; 3E–3F rights- and subscription-gated (G1 retention/usage rights; G2 owner-approved R2/cost).
- ~$2/month cloud budget remains a planning estimate, not a guarantee.
- Explicit stop: no real market-data persistence (local or R2) until retention rights are established and recorded.

### Verified merged main (before planning branch)

Exact merge commit `3bcb4b3a3444e1a695cc8f2a9552098e8325ba6f`. Local checks on `main`: `uv lock --check`, `uv pip check`, **156 passed** (1 existing Paho TLS warning), probe `disabled`, offline/mock risk defaults intact, `scripts/scan.py` passed.

### Next step

Await independent review of [PHASE3_PLAN.md](PHASE3_PLAN.md). Do not implement storage modules, create cloud subscriptions, or persist real market data until review acceptance and explicit owner implementation authorization.

## December 15, 2026 — Phase 2 scoped completion and merge

**Scoped Phase 2 ACCEPT and owner-authorized merge.** Independent review [comment 7744231223](https://github.com/heyronith/options/pull/2#issuecomment-7744231223) accepted the observational ingestion foundation at `09df7ee83cecf139bd7dfb4e387e78ef8d239f40` (documentation delta only since approved `380b862`). Owner authorized scoped Phase 2 closure and merging PR #2. This is **not** live execution certification, broad-universe readiness, executable-fill validation, or order authorization.

### Scoped acceptance (what Phase 2 closes)

- Offline Webull-exclusive market-data ingestion (HTTP option snapshots, equity MQTT, discovery, candles, pacing/admission).
- Candidate observational decision policy: 2 s observation freshness, 1 s observation skew, ≤150 ms clock-uncertainty FUTURE bound; quote-change age/skew diagnostic-only.
- One authorized five-contract AAPL regular-session pilot meeting observational targets (124/124 availability, 620/620 slots, 122/124 candles, ~1.63 s recovery, zero unexplained reconnects/429s/clock faults).
- Strict quote-change baseline remains diagnostic and failing (~41% / ~11%); as-of/cache currency unresolved.

### Mandatory carry-forward gates (unresolved; block later claims)

These are **not** resolved by Phase 2 merge. They are mandatory gates for subsequent phases and any production-like use beyond the scoped observational foundation:

| Gate | Requirement |
|---|---|
| Data permissions / retention / derived use | Verify Webull (and any OPRA/non-display) storage, retention, and derived-use rights before any real market-data persistence (including private R2). Rights are deferred to a Phase 3 precondition — **not** marked resolved. |
| Historical BBO / as-of chain | No quote-based fill claims or executable historical evaluation without point-in-time bid/ask and as-of evidence. |
| Provider currency uncertainty | Observational pairs ≠ provider-confirmed market freshness; as-of remains unavailable. |
| Wider metadata / calendar / admission | December 18 AAPL monthly scope must be renewed; broader symbols/expirations need independent terms and admission validation. |
| Sustained market-data reliability | Single five-contract pilot is not sustained multi-session or multi-symbol production reliability. |
| Live risk monitoring | Production risk/monitoring remains gated; no live order path. |
| Cloud subscription | No Cloudflare/R2 (or other) subscription without explicit owner approval and cost verification (~$2/mo estimate is planning only). |

### Merge and next step

PR #2 merged under owner authorization (`3bcb4b3`). Default remains offline/mock; order submission and live mode stay disabled. Phase 3 implementation must not start until the comprehensive Phase 3 plan passes independent review. Synthetic-only storage/replay design may be planned; real market-data persistence remains blocked until retention rights are established.

## December 15, 2026 — candidate-policy production pilot + owner architecture decisions

**One owner-authorized read-only production pilot** under the candidate observational decision policy (`380b862` / implementation `480489f`). Independent review [comment 7744013959](https://github.com/heyronith/options/pull/2#issuecomment-7744013959) accepted offline work for this limited diagnostic and held Phase 2 merge. No automatic auth retry, no expansion, no orders, no merge, no Phase 3, no cloud subscription setup. Aggregate redacted results only; no raw books, tokens, credentials, or contract identifiers retained in Git.

### Host clock preflight (required before auth)

Unauthenticated public NTP (server−host convention; practical estimate only). Proceed rule: ≥2 credible low-delay (RTT ≤50 ms) samples with `|offset|+uncertainty ≤ 150 ms`. Timestamps not rewritten.

| When | Host | Offset | RTT | Unc | \|o\|+unc | Low-delay | Bound OK |
|---|---|---:|---:|---:|---:|---|---|
| Preflight | Google | +71.09 ms | 24.07 ms | ±17.04 ms | 88.13 | yes | yes |
| Preflight | Google | +71.35 ms | 20.87 ms | ±15.43 ms | 86.78 | yes | yes |
| Preflight | Google | +74.75 ms | 13.62 ms | ±11.81 ms | 86.56 | yes | yes |
| Preflight | Cloudflare | +81.14 ms | 21.77 ms | ±15.88 ms | 97.02 | yes | yes |
| Preflight | Cloudflare | +73.49 ms | 6.62 ms | ±8.31 ms | 81.80 | yes | yes |
| Preflight | Apple | +74.69 ms | 43.52 ms | ±26.76 ms | 101.45 | no | yes |
| Preflight | NIST | +87.84 ms | 62.05 ms | ±36.02 ms | 123.87 | no | yes |
| Post-run | Google | +74.62 ms | 15.39 ms | ±12.70 ms | 87.32 | yes | yes |
| Post-run | Google | +74.87 ms | 13.43 ms | ±11.71 ms | 86.58 | yes | yes |
| Post-run | Google | +74.67 ms | 13.67 ms | ±11.83 ms | 86.50 | yes | yes |
| Post-run | Cloudflare | +73.78 ms | 6.39 ms | ±8.19 ms | 81.98 | yes | yes |
| Post-run | Cloudflare | +73.39 ms | 6.22 ms | ±8.11 ms | 81.50 | yes | yes |
| Post-run | Apple | +78.89 ms | 54.04 ms | ±32.02 ms | 110.90 | no | yes |
| Post-run | NIST | +86.46 ms | 59.51 ms | ±34.76 ms | 121.21 | no | yes |

Credible low-delay bound-OK counts: **5** preflight, **5** post-run. `session_window` True. `max_clock_uncertainty_ns=150_000_000`. Host still lags public NTP by ~70–81 ms; the 150 ms bound is an experimental FUTURE reject ceiling, not measured clock correction.

### Command and authentication

Exact head before run: `380b8625dc8bf0c1edad8a2b1afacbe135d9ec20`. Draft PR #2 unmerged.

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python -m optionsbeta.market_data.probe \
  --authorize-read production --local-env --stock AAPL --regular-session --verify-in-app
```

Authentication: one `verification_pending` line, then `session_verified`. No second login attempt. Process wall ~254 s; exercise elapsed 178.403 s including 130.195 s pilot. Chicago wall clock around 11:37–11:41 CST on December 15, 2026.

### Protocol (unchanged scope)

35 isolated equity samples → screen 10 nearby Dec 18 AAPL monthly contracts → freeze five → 130 one-second pilot samples → controlled reconnect after sample 65. Candidate policy `observational_freshness_skew`. `measure()` dual-mode sampling. Provider-confirmed as-of unavailable; event-time baseline remains heuristic and is **not** the decision gate.

### Acceptance metrics (post-warmup excluding recovery; n=124 samples, 620 admitted slots)

| Metric | Observational (candidate gate) | Strict event-time baseline (diagnostic) | Target |
|---|---:|---:|---|
| Samples with any pair | 124/124 (**100%**) | 51/124 (**41.13%**) | ≥95% |
| Synchronized slots | 620/620 (**100%**) | 69/620 (**11.13%**) | ≥80% |
| Current candle samples | 122/124 (**98.39%**) | same candles | ≥95% |

| Recovery / continuity | Value | Target |
|---|---:|---|
| Reconnect → first observational pair | 1_631_121_166 ns (~1.631 s) | ≤20 s |
| Reconnect → first strict pair | 1_631_122_000 ns (~1.631 s) | ≤20 s |
| Unexplained reconnects | 0 (1 controlled only) | 0 |
| HTTP 429 / option request errors | 0 | 0 |
| `clock_discontinuity_breaks` | 0 | 0 |

Common and independent recovery exclusions both dropped **1** sample. Observational steady on the common recovery window matched the independent observational window (124/124, 620/620).

Full-run observational availability 129/130 (99.23%), slots 645/650 (99.23%); strict 54/130 (41.54%), slots 73/650 (11.23%). Longest empty observational run 1 sample (reconnect slot); strict longest empty 9.

### Pilot gates vs strict diagnostic gates

| Gate | `gates` (observational / pilot) | `strict_diagnostic_gates` |
|---|---|---|
| full_run | true | true |
| availability | **true** | false |
| synchronized | **true** | false |
| candles | true | true |
| recovery | true | true |
| connections | true | true |
| budget | true | true |

Runtime `status=exercise_observed`, `final_state=ready`. RTH session seen. Sustainable admission; metadata_qualified 232; staged admitted 5; excluded_capacity 0. Generations 2, gaps 1, overflows 0, paced True. Peak 62/240 option requests per rolling minute; 178 slots remaining at peak. `provider_valid_as_of=unavailable`, `event_time_baseline_is_heuristic=True`, `event_time_baseline_is_decision_gate=False`.

### Equity, stream, and batch diagnostics

Equity-only stage: connected 35/35, fresh 34/35 (29/30 post-warmup); candle tail p50 189. Screen returned 30/30, liquid 9/10, wide_or_thin 4. During option pilot: connected 129/130, fresh equity 129/130.

Stream journal aggregates: accepted 464, conflict 1, quality_block/recovered 1, controlled reconnect 1, network 1, status notices 3, invalidated 2, cancelled 1. Signed age p50 ~28.2 ms / p95 ~340.9 ms / max ~522.3 ms (includes negative leads within uncertainty: gen1 min −25.4 ms, gen2 min −22.0 ms). Delivery lag p50 ~0.30 ms. Gen2 start→first_book ~521 ms. No separate `future` reject counter appeared in this run’s stream counts (contrast prior dual-metric diagnostic with 174 future rejects under zero future tolerance).

| Batch / ingest | Count |
|---|---:|
| Source-change accepted | 443 |
| Unchanged reobservations | 202 |
| Duplicate receipts | 0 |
| Usable observational pairs at batch | 645/645 (100%) |
| Event-time baseline at batch | 235/645 (36.43%) |
| `not_event_time_baseline` after observational path | 410 |
| Stale ingest fraction | 0 |
| Obsolete rows | 0 |

| Distribution | n | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Observation age | 645 | 108 ms | 136 ms | 158 ms | 168 ms |
| Quote-change age | 645 | 1.481 s | 3.441 s | 4.851 s | 6.840 s |
| Observation skew | 645 | 86 ms | 281 ms | 369 ms | 482 ms |
| Quote-change skew | 645 | 1.243 s | 3.067 s | 4.664 s | 6.719 s |
| HTTP latency | 129 | 108 ms | 136 ms | 158 ms | 168 ms |

Sampled misses (strict decision slots): `not_event_time_baseline` 572, `disconnected` 5. Observational sampled pairs p50/p95/max = 5/5/5; strict sampled pairs p50/p95/max = 0/2/3.

### Interpretation

1. **Candidate observational acceptance targets were met** on this single authorized five-contract regular-session pilot: availability 100%, slots 100%, candles 98.39%, recovery ~1.63 s, zero unexplained reconnects/429s/clock faults.
2. **Strict event-time baseline still fails** (~41% / ~11% slots). Quiet reobservations (202) and quote-change ages (p50 ~1.5 s, p95 ~3.4 s) continue to explain most of the gap versus the diagnostic 2 s / 1 s quote-change heuristics.
3. Observational validity remains **not** provider-confirmed executable currency. As-of, cache behavior, retention/usage rights, and historical BBO coverage remain unresolved. Snapshot/READY under this policy are candidate observational gates only.
4. Passing this limited pilot is **not** automatic merge, broad production certification, order enablement, or Phase 3 start. Independent review of these results is required next.
5. No further authenticated session without a new explicit owner authorization.

### Owner-approved architectural decisions (subsequent phases; not implemented here)

Documented direction only. Subject to market-data rights verification and cost confirmation. **No cloud account/subscription setup and no Phase 3 implementation in this change.**

| Decision | Intent |
|---|---|
| Cumulative integration and production-like validation every phase | Each later phase must carry forward offline + (when authorized) production-like integration evidence; phase completion is not offline-only. |
| Cloudflare R2 for compressed historical Parquet | Private object storage for partitioned, compressed historical datasets; not on the quote/order hot path. |
| DuckDB for direct cloud dataset queries | Research/replay queries against R2 Parquet without requiring a full local historical copy. |
| Minimal local SQLite operational storage | Small authoritative operational journal (orders, capital, risk, system state); not a bulk market-data warehouse. |
| Asynchronous storage outside the execution path | Writers buffer off the hot path; never block risk/order handling on analytics I/O. |
| Estimated initial cloud budget ~$2/month | Planning estimate only — not a hard cost guarantee; re-verify before any subscription. |

See `ARCHITECTURE.md` §11 and `IMPLEMENTATION_PLAN.md` Phase 3 row / validation notes for the recorded design direction.

### Safeguards unchanged

Offline/mock defaults, both 5% caps, settled cash, no leverage, single long call/put, no overnight, disabled order submission/live mode. Webull exclusive. PR #2 remains draft and unmerged pending independent review of this pilot evidence.

## December 15, 2026 — candidate observational decision policy

**Owner-authorized simplified temporal policy revision.** No comprehensive calibration framework. Initial thresholds taken from existing production measurements (host lag ~80 ms with NTP uncertainty tens of ms → 150 ms clock-uncertainty bound; observation age/skew remain 2 s / 1 s). Quote-change age/skew demoted to diagnostic-only. No authenticated pilot in this commit — **owner approval requested** after independent offline/CI review.

### Candidate policy

| Parameter | Value | Role |
|---|---|---|
| Clock uncertainty tolerance | 150 ms | FUTURE reject only beyond this lead vs receipt/now |
| Observation freshness | 2 s | Candidate decision gate |
| Observation synchronization | 1 s | Candidate decision gate |
| Quote-change age | 2 s magnitudes retained | Diagnostic only |
| Quote-change skew | 1 s magnitudes retained | Diagnostic only |

Preserved: original source timestamps, monotonic provenance, ContinuityGuard owner-loop samples, receipt/HTTP paired-elapsed checks, transport/risk/credential safeguards. Explicit: observational validity ≠ provider-confirmed market freshness / as-of (still unavailable).

### Code changes

- `snapshot()` / READY status use observational gates; `strict_event_time_view` / `measure().event_time` retain original strict baseline for comparison.
- `pilot_gates` accept on observational post-warmup + observational recovery; `strict_diagnostic_gates` reported separately.
- Ingest FUTURE uses `max_clock_uncertainty_ns` (default 150 ms) across MQTT decode, depth, equity stream, and `put_quote`.

### Offline validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv pip check
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked pytest -q
```

Observed: lock and pip check passed; **156 passed**, 1 existing Paho TLS warning; probe disabled; offline/risk defaults safe; `scripts/scan.py` passed. Push CI and PR CI passed on `480489f`.

### Requested next step (executed under separate owner authorization)

One owner-authorized read-only regular-session five-contract pilot under this candidate policy was run after independent offline acceptance; results are in the section **candidate-policy production pilot + owner architecture decisions** above. No merge, orders, expansion, or Phase 3 without further authorization.

## December 15, 2026 — dual-metric regular-session diagnostic (`bd09b6d` / `04a23ea`)

**One owner-authorized read-only production diagnostic only.** Independent review [comment 7743347141](https://github.com/heyronith/options/pull/2#issuecomment-7743347141) accepted offline corrections for this limited pilot and held Phase 2 merge. No automatic auth retry, no expansion, no orders, no merge, no Phase 3. Aggregate redacted results only; no raw books, tokens or credentials retained in Git.

### Preconditions

- Exact head before run: `bd09b6db2f7c7ae3bc4da09f31e1214cec709bf8` (implementation `04a23ea`). Draft PR #2 unmerged.
- Host clock vs public NTP immediately before launch (offset ≈ server−host convention via client NTP math; practical estimate only): Google about +81 ms (RTT ~22 ms, unc ±16 ms), Apple +78 ms, Cloudflare +84 ms. Session window open. Timestamps not rewritten; no future-tolerance change.
- Command (owner present for one in-app approval):

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python -m optionsbeta.market_data.probe \
  --authorize-read production --local-env --stock AAPL --regular-session --verify-in-app
```

- Authentication: one `verification_pending` line, then `session_verified`. No second login attempt. Wall time ~254 s process; exercise elapsed 178.521 s including 130.207 s pilot.

### Protocol (unchanged scope)

35 isolated equity samples → screen 10 nearby Dec 18 AAPL monthly contracts → freeze five → 130 one-second pilot samples → controlled reconnect after sample 65. `measure()` dual-mode sampling. Provider-confirmed as-of unavailable; event-time baseline remains heuristic.

### Dual-metric results (post-warmup excluding recovery; n=124 samples, 620 admitted slots)

| Metric | Observational | Strict event-time baseline | Target |
|---|---:|---:|---|
| Samples with any pair | 74/124 (**59.68%**) | 36/124 (**29.03%**) | ≥95% |
| Synchronized slots | 363/620 (**58.55%**) | 61/620 (**9.84%**) | ≥80% |
| Current candle samples | 122/124 (**98.39%**) | same candles | ≥95% |

Common and independent recovery exclusions both dropped **1** sample (`recovery_slots_excluded` = `observational_recovery_slots_excluded` = 1). Observational steady on the common window matched the independent observational window at these counts.

| Recovery | Observational | Strict |
|---|---:|---:|
| Reconnect → first pair (ns) | 1_638_329_083 (~1.638 s) | 1_638_374_333 (~1.638 s) |

Full-run observational availability 77/130 (59.23%), slots 378/650 (58.15%); strict 36/130 (27.69%), slots 61/650 (9.38%). Longest empty observational run 4 samples; strict 8 (steady) / 10 (full).

### Gates (strict production acceptance still uses event-time baseline)

`full_run` True · `availability` False · `synchronized` False · `candles` True · `recovery` True · `connections` True · `budget` True. Runtime `status=incomplete`, `final_state=degraded`. RTH session seen. Sustainable admission; qualified metadata 232; staged admitted 5; excluded_capacity 0. Generations 2, gaps 1, overflows 0, paced True. Peak 162/240 option requests per rolling minute. `clock_discontinuity_breaks=0`. `provider_valid_as_of=unavailable`, `event_time_baseline_is_heuristic=True`.

### Source-change vs quiet reobservation and ages

| Batch outcomes (option HTTP) | Count |
|---|---:|
| Accepted (source-change / new ingest) | 449 |
| Unchanged reobservations | 186 |
| Duplicate receipts | 0 |
| Usable observational pairs at batch | 384/635 (60.47%) |
| Event-time baseline at batch | 156/635 (24.57%) |
| `no_stock` at batch | 251 |
| `not_event_time_baseline` after observational OK | 228 |
| Incomplete batches | 133 |
| Stale ingest fraction | 0 |

| Distribution | n | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Observation age (ns) | 635 | 104 ms | 130 ms | 146 ms | 212 ms |
| Quote-change age (ns) | 635 | 1.495 s | 3.092 s | 4.605 s | 6.173 s |
| Observation skew (ns) | 384 | 92 ms | 318 ms | 384 ms | 508 ms |
| Quote-change skew (ns) | 384 | 1.169 s | 2.760 s | 4.172 s | 5.266 s |
| HTTP latency (ns) | 322 | 104 ms | 130 ms | 146 ms | 213 ms |

Sampled misses (decision slots lacking strict view): `no_stock` 260, `not_event_time_baseline` 317, `observation_skew` 7, `disconnected` 5. Stream journal aggregates: accepted 287, future 174, quality_block/recovered 97, controlled reconnect 1, status notices 3. Equity-only stage: connected 35/35, fresh 23/35 (19/30 post-warmup); screen returned 30/30, liquid 9/10, wide_or_thin 4.

### Isolation (both diagnostic targets failed — no automatic repeat)

1. **Observational shortfall** is dominated by missing fresh stock at sample time (`no_stock`), not observation skew. Fresh equity samples were only 77/130. MQTT `future` rejects (174) remain material with an ~80 ms host lag estimate; delivery lag p50 ~0.26 ms.
2. **Strict shortfall** is largely quiet/unchanged books: 186 reobservations, quote-change age p50 already ~1.5 s and p95 ~3.1 s against a 2 s heuristic, and quote-change skew p50 ~1.17 s against a 1 s heuristic. After observational OK, 228 batch rows still failed event-time baseline.
3. Observational coverage (~60%) exceeds strict (~29% / ~10% slots) but **does not** meet the 95%/80% diagnostic targets. HTTP success and observational pairs are **not** validated executable currency; as-of remains unknown.
4. Recovery, candles, pacing/quota and controlled reconnect behaved as designed. Failure is coverage currency under the revised clocks, not reconnect plumbing.
5. **No further authenticated session** without a new explicit owner authorization. If a follow-up is authorized, prioritize host-clock tighter sync and stock-stream continuity analysis before any policy change. An owner-approved execution-validity policy discussion is only warranted after observational targets are credible; they are not, on this evidence.

### Safeguards unchanged

Offline/mock defaults, both 5% caps, settled cash, no leverage, single long call/put, no overnight, disabled order submission/live mode. Webull exclusive. PR #2 remains draft.

## December 15, 2026 — targeted measurement/continuity corrections (comment 7742907933)

**HOLD diagnostic launch.** Fixed production-critical defects from [comment 7742907933](https://github.com/heyronith/options/pull/2#issuecomment-7742907933) without architectural redesign. No authenticated retest, merge, orders, or Phase 3.

### Corrections

| Defect | Fix |
|---|---|
| Atomic sampling | `MarketRuntime.measure()` captures one paired UTC/mono cutoff and evaluates both modes for all symbols without external equality gates. Public `snapshot`/`observational_view` keep current-only cutoff contract. Validation and reconnect watcher use `measure()`. |
| Continuity misuse | ContinuityGuard observes owner-loop current samples only. MQTT receipt→processing uses independent `paired_elapsed_ok`. Queued older receipts no longer look like wall reversal. |
| Clock fault fencing | Fault invalidates state, resets continuity, sets transport failure, revokes in-flight polls, and forces controlled reconnect (or fail-closed). Pre-fault books cannot resurrect without recovery. |
| Mono provenance | Real `webull.http` / `webull.mqtt` observations require paired monotonic stamps; no silent UTC-only fallback. |
| Recovery windows | Common/strict recovery window retained for comparable dual metrics; independent observational recovery slots/window also reported with documented denominators. Source-change vs reobservation aggregates included. |

### Offline validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv pip check
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked pytest -q
```

Observed: lock and pip check passed; **155 passed**, 1 existing Paho TLS warning; probe disabled; offline/risk defaults safe; `scripts/scan.py` passed. Push CI and PR CI passed on `04a23ea`. Regressions: advancing-on-every-read clock (external cutoff fails, `measure` works; strict ⊆ observational), interleaved older receipt after owner sample, wall jump fault + no pre-fault resurrection.

## December 15, 2026 — temporal review corrections (comment 7742303027)

**HOLD for independent re-review on PR #2.** Implemented the five findings from [comment 7742303027](https://github.com/heyronith/options/pull/2#issuecomment-7742303027) against head `d234c21` plus this correction commit. No authenticated retest, merge, orders, or Phase 3.

### Corrections

| Finding | Correction |
|---|---|
| (1) `Observation.retrieval_ns` NameError | Import aliased `retrieval_ns`; property regression covers request-start age |
| (2) Monotonic / discontinuity guard | Paired UTC+mono samples on HTTP attempt and MQTT receipt; mono age/RTT; `ContinuityGuard` invalidates generation on discontinuity; replay-clock regressions |
| (3) Same-session stamps | `same_session(now, *stamps)` requires current RTH session for quote-change and retrieval stamps; prior-session quiet HTTP books fail observational pairing |
| (4) Observational runtime guards | `observational_view` shares transport/admission/generation/session fences with `snapshot`; validation samples both at one atomic cutoff; recovery times reported independently |
| (5) Provenance / labeling | Real HTTP options require request timestamps; MQTT rejects request stamps; reobservation HTTP-only (synthetic fixtures exercise equivalent); `event_time_baseline_is_heuristic=True`; `provider_valid_as_of=unavailable`; no invented as-of |

Also: `_complete_books` / `_select` / `equity()` pass `now_mono_ns` so mono-stamped MQTT books remain selectable.

### Next production diagnostic (prepared; not run)

Objective: establish whether Webull provides sufficiently reliable data for the intended live architecture—not merely pass prior timestamp gates.

Protocol (owner-authorized only; identical five-contract staged pilot):

1. Host clock verified near ±10 ms before start; leave timestamps unchanged.
2. Same command path as prior pilots: production read-only probe, AAPL, regular session, staged five-contract universe, 130 samples, controlled reconnect after sample 65.
3. Report independently at each sample cutoff:
   - observational availability / synchronized slots (`observational_*` fields)
   - strict event-time baseline availability / slots (`snapshot` / `event_time_baseline_*`)
   - reobservation vs accepted source-change counts, observation ages, quote-change ages, skews, HTTP latency, quota peak
   - `reconnect_to_first_observed_pair_ns` vs `reconnect_to_first_pair_ns`
   - `post_warmup_excluding_recovery` vs `observational_post_warmup_excluding_recovery`
4. Interpret: if observational passes and strict fails, discuss evidence-based execution data-quality policy with owner—do not silently relax gates or claim validated executable currency from HTTP success. Provider-confirmed as-of remains unknown.

No authenticated run until the owner explicitly authorizes that diagnostic after this offline correction is independently reviewed.

### Offline validation

```text
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv pip check
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked pytest -q
UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked python -m optionsbeta.market_data.probe
.venv/bin/python scripts/scan.py
```

Observed: lock and pip check passed; **152 passed**, 1 existing Paho TLS warning; probe `{"status": "disabled"}`; offline/mock/risk assertions passed; `scripts/scan.py` and `.env` ignore check passed. Push CI `49595167982` and PR CI `49595186703` both passed on `a3ff483`.

## December 15, 2026 — temporal validity model (Webull-exclusive)

**Offline implementation on `phase-02-market-data` after independent design review [comment 7741717861](https://github.com/heyronith/options/pull/2#issuecomment-7741717861).** No authenticated retest, merge, orders, Phase 3, or provider change. Owner retains Webull exclusively.

### Finding

Prior gates treated Webull option `quote_time` (last BBO change) as observation freshness and required stock MQTT event time ≈ option `quote_time` within 1 s. Quiet books and non-coincident quote changes were misclassified. Successful HTTP retrieval does not prove provider-confirmed as-of currency; as-of remains unavailable for option snapshots.

### Decision and tradeoffs

| Approach | Outcome |
|---|---|
| Keep quote-time age/skew as sole freshness/sync gates | Rejected: conflates change time with retrieval |
| Add paid OPRA stream / alternate provider | Rejected by owner: Webull exclusive |
| Amended temporal model | Accepted: separate clocks; dual metrics; trading gates on strict event-time baseline heuristic |

Implemented:

- Observation freshness from HTTP **request start** (after quota wait), else stream **receipt**. Never `available_ns`.
- HTTP reobservation of unchanged BBO+`quote_time` refreshes request/receipt only; source timestamps preserved; suppression/conflict/future/obsolete rules retained; MQTT retransmission stays duplicate.
- Observational sync vs strict event-time baseline metrics both reported. `snapshot()` / trading readiness require the event-time baseline heuristic. Pilot gates remain on that coverage; observational coverage is not production acceptance.
- Equity HTTP depth recovery may use older quote-change as identity context only; subsequent MQTT liveness still required.
- Cursor rules under `.cursor/rules/` encode AGENTS.md plus temporal validity.

### Validation (superseded by review-corrections section above)

Earlier offline result on `d234c21`: **143 passed**, 1 existing Paho TLS warning.

### Remaining blockers

- No owner-authorized production retest under the amended model.
- Entitlements, retention/derived-use rights, and historical BBO/as-of chain remain unresolved.
- Await independent technical review of review corrections before merge or Phase 3.
- Numeric 2 s / 1 s budgets unchanged in magnitude but not semantically equivalent to prior pilot gates.

## December 15, 2026 — corrected-clock repeat and suitability decision

**Stop the pilot. The tested Webull equity MQTT and option snapshot configuration is unsuitable for the intended short-horizon system under the approved limits.** Equity availability recovered. Option availability and pair synchronization failed again. No further repetitive runs, scaling, trading, merge or Phase 3. See the [independent diagnostic review](https://github.com/heyronith/options/pull/2#issuecomment-7739885497).

### Time verification

The owner refreshed macOS automatic time. The Mac still lagged roughly 58 ms (Google +58.91 ms, RTT 18.99 ms, uncertainty ±9.59 ms, NIST +57.74 ms, RTT 34.77 ms, ±18.00 ms). The owner then ran a one-time system synchronization. No application time corrections, timestamp rewriting or future tolerance. Offsets below are server minus host, in ms. These are unauthenticated public NTP checks. Each round checked reply mode, synchronization, stratum, origin and server timestamps, and local clock continuity. Estimated uncertainty includes half network delay, upstream root distance and local timing allowance. These practical estimates cannot certify UTC accuracy. Path asymmetry can dominate higher-RTT readings.

| Chicago time | Server | Offset ms | RTT ms | Estimated uncertainty ms |
|---|---|---:|---:|---:|
| 09:25:24 | Google | −0.16 | 17.96 | ±9.07 |
| 09:25:31 | Google | +0.10 | 18.58 | ±9.37 |
| 09:25:37 | Google | +0.12 | 19.05 | ±9.65 |
| 09:25:48 | Google | −0.05 | 18.81 | ±9.50 |
| 09:25:48 | Apple | −0.18 | 47.75 | ±24.11 |
| 09:25:48 | Cloudflare | −1.04 | 7.02 | ±16.22 |
| 09:25:48 | NIST | +0.84 | 52.00 | ±26.05 |
| 09:26:16 | Google, warmup | −0.58 | 18.44 | ±9.30 |
| 09:27:56 | Google, in run | −2.25 | 18.22 | ±9.25 |
| 09:30:06 | Google, in run | −3.61 | 19.36 | ±9.78 |
| 09:30:06 | NIST, in run | −4.76 | 33.45 | ±17.34 |
| 09:30:06 | Cloudflare, in run | −4.73 | 7.11 | ±16.15 |

Multiple low-delay intervals fit within ±10 ms before the pilot. Other individual checks were less precise, including round trips above one second. Near the end, all four point estimates (including Meta at −3.61 ms) were within 5 ms of zero but uncertainties no longer proved a strict 10 ms bound. The last check was approximately 11 seconds before shutdown. Automatic approval review declined a separate post-run NTP check under the instruction to stop testing after failure. No workaround or further attempt.

### Identical protocol, one verified session

Ran the same regular-session command documented below on clean, independently inspected `f9a6710dd9ffbd3f831f7ed1b19920d6ef3a8ad3`, from 09:27:19 to 09:30:16 Chicago. No retry. Unchanged 2 s book age, 1 s source skew, zero future tolerance, 35 isolated stock samples, three screens of ten nearby December 18 AAPL monthly contracts, five frozen selections, 130 pilot samples, one controlled reconnect after sample 65. Same selection procedure, with no retained identifiers to prove identical individual contracts across runs. The stages took 177.092 s including 130.190 s in the pilot. All 30 screening rows returned and ten of 232 qualified contracts passed the screen. No expansion. The exercise completed and ended momentarily ready. That status does not imply reliable coverage.

| Approved gate | Previous | Corrected clock | Result |
|---|---:|---:|---|
| ≥95% evaluated samples with a fresh pair | 35.48% | 48/121 (39.67%) | Fail |
| ≥80% synchronized slots | 11.13% | 71/605 (11.74%) | Fail |
| ≥95% current candle availability | 97.58% | 119/121 (98.35%) | Pass |
| Recovery ≤20 s | 1.679 s | 4.655 s | Pass |
| No unexplained reconnects | 0 | 0 | Pass |
| Pacing and quota | 156/240 | 62/240 peak per rolling minute | Pass |

| Samples | Any usable pair | Fresh slots | Current candles | Longest available / empty runs |
|---|---:|---:|---:|---:|
| First 65 | 17/65 | 21/325 | 64/65 | 3 / 12 |
| Last 65 | 31/65 | 50/325 | 63/65 | 4 / 7 |
| Full | 48/130 (36.92%) | 71/650 (10.92%) | 127/130 (97.69%) | 4 / 12 |
| Recovery only | 0/4 | 0/20 | 3/4 | 0 / 4 |
| Excluding first five and recovery | 48/121 | 71/605 | 119/121 | 4 / 12 |

- Isolated stock was fresh and connected with candles on 35/35 samples, including 30/30 after warmup. Accepted all 91 messages. Candle tail was 57. Across the session, 465 accepted (293 then 172), zero future rejections versus 180/483 previously. Three zero-drop notices, one controlled interruption, one shutdown cancellation and two lifecycle invalidations. No quality blocks, overflow, unexplained reconnect or other stream rejection. MQTT queue peak one. Signed age ranged from +51.222 to +529.114 ms, with median +105.374 ms versus +13.799 ms previously. Fresh equity and connectivity on 129/130 option samples. Reconnect immediately blocked state. Two generations, one closed gap, first new equity book 526 ms after second generation start. Recovery was measured to the first synchronized pair. Full pilot candle tail p50/p95/p99/max 59/60/60/60 and usable pair count 0/2/4/4.
- Of 650 sampled slots, 372 lacked a current option, 202 exceeded source skew and five were disconnected. No missing-stock misses while connected. All 645 requested pilot rows returned with no obsolete discards. Of those, 166 (25.74%) were stale, 431 accepted and 48 duplicates. A further 233 failed skew, leaving 246 (38.14%) usable at response processing. A pair can age out before a one-second sample. Of 129 five-symbol batches, 127 had incomplete usable coverage. Zero option request errors or throttles. There were 132 calls including screening, with 178 slots of local headroom at peak. No reported discovery, candle or stream failure.

| Distribution, ms | n | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| MQTT signed age | 465 | 105.374 | 388.579 | 500.499 | 529.114 |
| Callback delivery | 465 | 0.362 | 0.479 | 0.761 | 17.587 |
| Screen option age | 30 | 1882.925 | 3233.017 | 3266.017 | 3266.017 |
| Pilot HTTP | 129 | 112.639 | 170.650 | 369.645 | 387.365 |
| Quota wait | 129 | 0.000417 | 0.000541 | 0.000667 | 141.524 |
| Processing | 129 | 0.400 | 0.576 | 0.669 | 1.112 |
| Option age at receipt | 645 | 1576.327 | 3086.453 | 3986.569 | 5524.480 |
| Equity age at usable pair | 246 | 372.171 | 671.365 | 779.723 | 780.506 |
| Absolute source skew | 645 | 1232 | 2730 | 3607 | 5208 |

### Implications

Clock correction coincided with removal of the equity rejection problem. It did not fix the decision-data gap. The local clock cancels in a comparison of two source timestamps. [Webull quote_time](https://developer.webull.com/apis/docs/reference/option-snapshot/) records the last bid/ask update. HTTP latency measures a separate interval. Repeated polling cannot force a new book. A current snapshot can legitimately describe an unchanged older quote. These aggregates cannot distinguish that case from caching or delivery delay. No backlog was observed at batch completion. Even counting every skew-only miss as usable would yield only 273/650 full-run slots (42%) with the observed books. This diagnostic upper bound leaves the original gate unchanged.

Do not rely on this path for short-horizon decisions, continuous position monitoring or fill simulation. The evidence supports the narrow equity/candle research path and limited option observation, subject to permissions. It does not prove universal Webull infeasibility or represent all series and sessions. [OpenAPI entitlement requirements](https://developer.webull.com/apis/docs/market-data-api/faq/) and the account's actual product, cache behavior, retention rights, historical executable quotes and as-of chain coverage remain separate questions. Before any redesign, obtain written provider clarification and independent review. Narrowing the research objective or evaluating an entitled streaming option feed and costs requires owner direction. Any future multi-symbol proposal also needs per-symbol liveness checks and bounded handling of implausibly future rejection watermarks. No provider change, purchase, persistence of raw data, orders, merge or Phase 3.

## December 15, 2026 — isolated AAPL and fixed five-contract production pilot

**HOLD. No expansion.** Read the [production failure review](https://github.com/heyronith/options/pull/2#issuecomment-7739187215). Changes in `1743801` separate instrument defects from socket failure. `6771dbe3ff9d8df7435f0584cd4050fc2f0f5653` was the clean production test head. Both [push](https://github.com/heyronith/options/actions/runs/49571082003) and [PR](https://github.com/heyronith/options/actions/runs/49571097531) CI passed. The owner approved these pilot thresholds before the run. No trading, subscription, credential storage, raw capture or Phase 3 actions.

### Protocol and decision

The first authorized launch ended without a usable report. The local output reader treated combined output as a single JSON document and discarded it. Its authentication outcome and any measurements are unknown. The owner reported approving that prompt and explicitly authorized one additional challenge. Reading individual redacted status lines resolved the reporting issue. No automatic login retries. One verified in-memory session covered all measured stages using the same SDK and budgets via `.venv/bin/python -m optionsbeta.market_data.probe --authorize-read production --local-env --stock AAPL --regular-session --verify-in-app`. No further login authorized.

The measured session ran about 09:12–09:15 Chicago time. Duration was 178.589 s from exercise start to shutdown, including isolation and screening, with 130.196 s in the option pilot. The controller finished all 130 samples and reported incomplete with a degraded final state. Only aggregate diagnostics are retained. The gate calculation and its boundary tests were added after the run and checked against its aggregates. They have no execution or scaling authority.

| Approved gate | Measured | Decision |
|---|---:|---|
| At least one fresh pair in ≥95% of evaluated samples | 44/124 (35.48%) | Fail |
| ≥80% synchronized contract slots | 69/620 (11.13%) | Fail |
| Current candle tail in ≥95% of evaluated samples | 121/124 (97.58%) | Pass |
| Controlled recovery within 20 s | 1.679146 s to first fresh pair | Pass |
| No unexplained reconnects | Two generations, one controlled gap | Pass |
| Pacing and quota | Peak 156/240 option starts per 60 s, 84 spare | Pass |

| One-second samples | Any pair | Synchronized slots | Current candle tail | Longest run with / without a pair | Candle count p50 / p95 / p99 / max |
|---|---:|---:|---:|---:|---|
| First 65 | 23/65 | 32/325 | 64/65 | 6 / 9 | 43 / 43 / 43 / 43 |
| Last 65 | 21/65 | 37/325 | 62/65 | 3 / 5 | 44 / 44 / 44 / 44 |
| Full pilot | 44/130 (33.85%) | 69/650 (10.62%) | 126/130 (96.92%) | 6 / 9 | 43 / 44 / 44 / 44 |
| Recovery interval alone | 0/1 | 0/5 | 0/1 | 0 / 1 | 0 / 0 / 0 / 0 |
| Excluding five warmup samples and recovery | 44/124 | 69/620 | 121/124 | 6 / 8 | 43 / 44 / 44 / 44 |

One sample landed in the measured outage. The outage duration comes from a monotonic observer, independently of the sample count. The controller immediately blocked views on disconnect. The first generation closed after 113.540 s, including isolation, contract discovery and screening. The second started after about 1 s of backoff. Connection / subscription / depth recovery / first accepted book occurred at 234 / 371 / 633 / 1282 ms in generation one and 221 / 339 / 560 / 560 ms in generation two, relative to each start. The second generation lasted 64.096 s until controlled shutdown. Counts of available pairs per full-run sample at p50 / p95 / p99 / max were 0 / 2 / 4 / 4.

### Attribution

- Equity and depth first, with no option requests. Connected 35/35 samples, fresh 26/35 and 24/30 after warmup. Candle tail available 34/35, maximum 42. First 96 messages yielded 57 accepted and 39 future-dated, 21 suppression and 20 recovery transitions, one status notice. Signed ages ranged from −68.406 to 385.164 ms. Median was 10.257 ms and p95 was 254.741 ms. Delivery lag p50 / p95 / p99 / max was 0.274 / 0.532 / 110.126 / 110.126 ms.
- Screened ten nearby strikes from 232 metadata-qualified December 18 AAPL monthly contracts. Three budgeted batches returned all 30 rows. Three observations were wide or thin. Nine contracts met the two-sided size ≥5 and spread ≤10% of ask rule on at least two screens. Selected five by qualifying count, relative spread and depth, without ranking by timestamp. No screening quote seeded decision state. Screen age p50 / p95 / p99 / max was 1357.377 / 2269.124 / 2604.239 / 2604.239 ms.
- Across the session, 483 equity messages yielded 303 accepted and **180 future-dated (37.27%)**. This was the only observed equity rejection category. Generation one recorded 189 accepted, 124 future, 67 blocks, 67 local recoveries and two zero-drop status notices. Generation two recorded 114 accepted, 56 future, 40 blocks, 40 recoveries and one zero-drop notice. Minimum / maximum signed age by generation was −68.406 / 401.558 ms and −31.117 / 445.424 ms. The sole network event was the controlled receive interruption. Two invalidations correspond to the drill and final cancellation. No unknown disconnects, overflows, reported drops, identity errors, decode failures or final discovery/stream/bar errors. MQTT queue peak was one. The earlier generic failure cannot be reconstructed retrospectively.
- During the option pilot the transport was connected in 129/130 samples, but equity was fresh in only 74/130. Of 650 sampled slots, 69 had pairs. The 581 misses comprised 275 without usable stock, 163 without a current option, 138 above one-second skew and five disconnected. These are mutually exclusive first-failing checks at sample time.
- 320 option calls including the three screening calls. Pilot only: 317 attempts, one cancellation on shutdown, 316 batch reports, 157 multi-symbol received batches. No 429 or other option HTTP failures. The 316 reports comprised 252 incomplete, one obsolete and 63 complete. All 593 requested observations in those reports returned. Two obsolete rows were fenced, leaving 591 current-generation receipts (99.66%). State outcomes were 452 accepted, 45 duplicates, 94 stale (15.91% of 591). Of 497 accepted or duplicate observations, 160 lacked a usable stock, 148 exceeded skew and 189 were usable at processing (31.87% of 593). This is separate from sampled availability.

| Distribution (ms except backlog) | n | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| MQTT signed receipt age | 483 | 13.799 | 278.348 | 385.164 | 445.424 |
| MQTT callback to loop | 483 | 0.301 | 0.585 | 5.428 | 110.126 |
| Pilot HTTP attempt including cancellation | 317 | 108.036 | 230.960 | 367.020 | 470.996 |
| Budget wait | 317 | 0.000417 | 143.106 | 148.467 | 152.114 |
| Processing | 316 | 0.189 | 0.394 | 0.455 | 0.543 |
| Due symbols | 316 | 0 | 2 | 3 | 4 |
| Option BBO age at receipt | 591 | 1345.117 | 2380.838 | 3192.884 | 4095.487 |
| Stock age at usable pair | 189 | 327.482 | 616.910 | 721.920 | 758.412 |
| Absolute source skew when fresh stock available, including stale options | 403 | 1049 | 2254 | 2920 | 3621 |

### Clock and provider limitations

[Webull's stream specification](https://developer.webull.com/apis/docs/market-data-api/data-streaming-api/) defines the Basic message timestamp and quote levels. SDK 3.1.3 BasicResult converts the integer from milliseconds. Its age is not one-way network latency. [Option quote_time](https://developer.webull.com/apis/docs/reference/option-snapshot/) records the last bid/ask update. Repeating an unchanged book cannot make it newer. All two-second age, one-second skew and zero future tolerance limits remain intact.

Immediately after the run, read-only `sntp -t 4 -n 3 time.apple.com` gave +82.864 ±46.988 ms. Three independent NTP exchanges to Apple time servers gave server-minus-host estimates of +82.982, +82.486 and +83.494 ms with round trips 48.285, 44.302 and 46.491 ms. These unauthenticated post-run checks suggest the Mac lagged enough to explain the apparent future stamps. They cannot establish the exact offset during the run or justify timestamp corrections. The clock was not changed. Source-to-source skew is independent of a common local clock offset, although clock errors can influence which books were available. No claim of permanent provider infeasibility. First verify host synchronization, then seek separate authorization for another same-size test. If skew persists, evaluate whether to restrict research to contemporaneously synchronized observations or stop the Webull-only pilot. No scaling or relaxed limits.

[OpenAPI permissions](https://developer.webull.com/apis/docs/market-data-api/faq/) remain distinct from actual read access. No verified account-specific retention grant, historical bid/ask service or as-of chain query. [Ticks](https://developer.webull.com/apis/docs/reference/option-tick/) are trade prints. Keep raw collection and historical fill evaluation disabled. No merge or Phase 3.

The production head passed 136 offline tests. After adding offline threshold checks the locked suite passed 137 tests, one existing Paho TLS warning. Ran `uv sync --extra dev --locked --python 3.12.13`, `uv lock --check --python 3.12.13`, `uv pip check`, `uv run --locked pytest -q`, disabled probe and risk assertions, diff checks and `.venv/bin/python scripts/scan.py`. New tests cover bounded redacted diagnostics, local suppression and recovery, snapshot conflicts, delayed messages, depth retries, identity failures, obsolete response counts, staged liquidity screening, threshold boundaries and failure to qualify.

## December 15, 2026 regular-session production exercise

**Production gate failed.** The owner requested an early start around 08:44 Chicago time and the redundant 09:00 automation was deleted. The clean checkout and draft PR matched `dc67de5f01b04fdde41cd575e96eb25c1b8fdd75`. Both CI runs passed. Verified Python 3.12.13, SDK 3.1.3 and the offline risk assertions. One owner-approved in-memory Webull session ran `.venv/bin/python -m optionsbeta.market_data.probe --authorize-read production --local-env --stock AAPL --regular-session --verify-in-app`. No repeat login, order operations or raw data retention.

All 130 samples completed in 130.156 seconds including shutdown. The probe returned incomplete and the final runtime state was degraded. The RTH session marker was observed. Discovery qualified 232 contracts, admitted up to 57 and excluded 175 for capacity. The admission model reported sustainable, but the stream did not sustain coverage.

| Samples | Any fresh pair | Synchronized pairs / admitted slots | Longest run with / without pairs | Current candle samples | Candle count p50 / p95 / p99 / max |
|---|---:|---:|---:|---:|---:|
| First 65 | 1/65 (1.54%) | 6/2,679 (0.224%) | 1 / 46 | 1 | 0 / 0 / 16 / 16 |
| Last 65 | 0/65 | 0/3,705 | 0 / 65 | 0 | 0 / 0 / 0 / 0 |
| Overall | 1/130 (0.77%) | 6/6,384 (0.094%) | 1 / 111 | 1 | 0 / 0 / 0 / 16 |

Fresh pair counts per sample were 0 at p50, p95 and p99 with a maximum of 6. Nine stream generations and two closed gaps were recorded. The last stream error was `malformed`. The stream was unavailable at sample 65, so no forced reconnect occurred. Controlled invalidation and recovery duration are unmeasured. MQTT queue peak was 1 with no overflow. No final discovery or candle error was reported. This build aggregates several validation errors into the same category. Add per-generation rejection counters before a further authorized run to isolate the failure without logging payloads.

Six option requests, four with multiple received symbols, produced four incomplete and two obsolete reports. Of 117 requested symbol observations, 77 counted as received (65.81%) and 24 were usable at processing (20.51%). Obsolete results are discarded before counting received rows. These counts do not establish provider omissions. No option call errors or throttles were recorded. Pacing passed. Peak was 6 requests in 60 seconds against 240 allowed locally, leaving 234. This low load cannot establish production capacity.

| Metric | n | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| Option request ms | 6 | 121.686 | 128.574 | 128.574 | 128.574 |
| Budget wait ms | 6 | 0.0005 | 135.563 | 135.563 | 135.563 |
| Processing ms | 6 | 0.836 | 1.112 | 1.112 | 1.112 |
| Backlog in symbols | 6 | 17 | 37 | 37 | 37 |
| Option age at receipt ms | 77 | 1793.595 | 5473.595 | 14638.595 | 14638.595 |
| Equity age at pairing ms | 24 | 362.077 | 599.264 | 599.298 | 599.298 |

Access alone does not establish retention rights or historical bid/ask coverage. Phase 2 remains on hold for diagnosis, successful regular-session validation and independent review. Keep PR #2 unmerged.

## Phase 2 targeted re-review — December 14, 2026

Read the [complete re-review of 9943974](https://github.com/heyronith/options/pull/2#issuecomment-7720924417). The AAPL pilot remains limited to December 18 monthly contracts. Renew the product rules and 2026 calendar and validate broader symbol and expiration coverage before any strategy evaluation.

- [Webull option snapshots](https://developer.webull.com/apis/docs/reference/option-snapshot/) distinguish quote and last-trade times. The read-only adapter still validates source fields. State retains only a typed bid, ask, sizes, identity, quality and book timestamp with original receipt and availability. Trade, volume, open interest, IV and Greeks are unavailable to decision consumers. No synthetic timestamps or auxiliary history. Future trade times still fail closed. Equal-time price or size changes suppress the book. An omission requires a newer BBO. State and polling regressions cover all four changed book fields, auxiliary-only updates, stale books, omission and recovery.
- The 130-sample production controller now reports coverage for the first and second 65 samples and overall. Temporal availability counts samples with any decision pair. Synchronized coverage divides total fresh pair observations by total admitted contract slots across samples. Received and usable fractions use requested symbols across completed batch reports. Zero denominators are unavailable. The report includes longest available and empty sample runs, candle availability and tail quantiles. A separate event-driven observer measures monotonic time from forced disconnect to first observed usable pair in a later stream generation. A missing recovery duration cannot establish recovery. Sampled coverage cannot prove continuous readiness between samples.
- December 15 at 09:00 Chicago is scheduled for a single owner-approved app challenge. No authenticated run during this correction. Report actual coverage, recovery, latency, quote ages, candle counts, rolling peak and errors independently of the exercise status.
- Rechecked [permissions](https://developer.webull.com/apis/docs/market-data-api/faq/), [subscriptions](https://developer.webull.com/apis/docs/market-data-api/subscribe-quotes/), [option trades](https://developer.webull.com/apis/docs/reference/option-tick/), [bars](https://developer.webull.com/apis/docs/reference/option-historical-bars/) and SDK 3.1.3. No verified historical BBO or as-of chain query, account entitlement lookup or US account-specific storage license found. Check active non-display products in My Permission and applicable signed agreements before retention or replay. Keep raw persistence and historical fill evaluation disabled.
- Locked Python 3.12.13 validation using the commands below passed with 130 tests and one existing Paho warning. Lock, dependency compatibility, offline safety, diff, index and historical artifact checks passed. Await independent review and owner authorization. No merge or Phase 3.

## Phase 2 independent review corrections — December 14, 2026

**Hold for re-review.** This section supersedes the checkpoint below. Reviewed the [complete changes-required comment](https://github.com/heyronith/options/pull/2#issuecomment-7714034686) on `ac2c82d`. PR #2 stays draft. No change to the provider, safety policy or phase boundary. Production access here means owner-approved, transient market-data diagnostics only.

### Contract qualification and production evidence

- `9655f59` introduced a dated resolver for the December 18, 2026 standard AAPL monthly series. Scope starts December 14, 2026 at midnight Eastern and ends at that series' regular close. All other products, dates, adjustments and unsupported metadata remain excluded. A dated rule narrows coverage and needs renewal. It avoids maintaining a manual table of thousands of instrument IDs. Webull remains the only feed.
- [Webull's contract schema](https://developer.webull.com/apis/docs/reference/option-contract-list/) supplies OCC identity, root, strike, penny indicator, cycle, rights, status and deliverables. Contract settlement must be physical. The separate delivery leg must be a single full-allocation equity delivery of 100 matching shares, regular T+1. The schema lists CCC as an equity clearing code. Unsupported codes fail closed. `bc252f1` compares exact decimal strike to the OCC suffix in thousandths without rounding, including for long zero-padded representations. Underlying identity must also match the stock snapshot. A matching symbol with a different option ID fails.
- Reviewed [Cboe's 2026 expiration calendar](https://cdn.cboe.com/resources/options/Cboe2026OPTIONSCalendar.pdf), [Nasdaq's holiday schedule](https://www.nasdaq.com/market-activity/stock-market-holiday-schedule), [Cboe's selected products](https://ir.cboe.com/news/news-details/2026/Cboe-Launches-Extended-Trading-Sessions-for-Select-Single-Stock-and-ETF-Options/default.aspx) and [expiration-day trading hours](https://www.cboe.com/document/tech-spec/document/technical-specifications/equity-options-extended-trading-hours-faq/). For this series the RTH cutoff is 16:00 ET and C1 curb ends 16:15 ET. Only RTH is in scope. Scheduled hours cannot establish broker access or an absence of halts. The calendar handles 2026 holidays, weekends, DST and early closes and fails closed outside 2026.
- [OCC By-Laws, Article I, Expiration Time](https://www.theocc.com/getcontentasset/3309eceb-56cf-48fc-b3b3-498669a24572/dfc3d011-8f63-43f6-9ed8-4b444333a1d0/occ_bylaws.pdf) gives the standard expiration time of 22:59 Central (23:59 Eastern). [Nasdaq ISE Options 3, sections 1 and 3](https://listingcenter.nasdaq.com/rulebook/ise/rules/ISE%20Options%203) and affirmative Webull penny membership give simple AAPL quoting increments of $0.01 below $3 and $0.05 at or above $3. These rules describe quoting increments only. No broker exercise deadline, fill, affordability or trade approval is inferred.
- Three additional owner-verified, after-hours checks used `.venv/bin/python -m optionsbeta.market_data.probe --authorize-read production --local-env --stock AAPL --samples 1 --verify-in-app --static-check`. The first isolated a leg clearing mismatch. The second confirmed CCC but still excluded every row. After the exact OCC comparison change, the third counted **3,596 records on 18 pages, 232 qualified, 3,364 excluded, zero duplicates**. One qualified contract matched the stock snapshot ID, OCC symbol, option snapshot ID and history group ID. This is aggregate evidence only. The earlier responses were discarded, so their exact strike formatting cannot be reconstructed.
- The final sampled option request took 116.7205 ms through normalization. The quote was 17,669.98327 seconds old and the equity depth was 4,159.30652 seconds old. Neither was usable. Each corrected historical check validated 200 option M1 rows spanning 269,940 seconds, and 390 completed stock minutes. The option sample spans gaps. This does not measure maximum lookback or sustained throughput. No raw observations or credentials were retained.

### Polling, time and candles

- `6c58faa` adds monotonic spacing in addition to the [per-endpoint limits](https://developer.webull.com/apis/docs/rate-limits/). At 20% headroom 300/min becomes 240/min, or at least 250 ms between option starts. Sandbox spacing is 2.5 s and the default one-second cadence reports degraded there. No idle burst credit. Admission considers recent service time, one spare dispatch where feasible and position capacity, with the configured shortlist as a ceiling. The runtime exposes capacity exclusions, transport status, per-pair availability and bounded coverage histories separately. Failures revoke transport health. A single omission suppresses that book without hiding valid neighbors.
- Deterministic simulations exercise 100 candidates with 36 or 100 liquid, a position, 530 dispatches per workload, 80 ms virtual latency, an omission and a 429. The tests check every rolling window, spacing, all admitted symbols, position priority, cooldown and recovery. At default pacing 57 candidates plus one position fit this policy. At simulated 400 ms service admission drops to 20 total and at 600 ms to the position alone with degraded status. These are controlled inputs and test assertions.
- `snapshot(symbol)` is a synchronous current decision. A supplied cutoff must exactly match the owner clock. Provider, receipt and processing time, stream generation, membership revision and state generation travel with the view. Tests cover a queued book, recovery, partial suppression, transport failure, stale cutoff after refresh, and delayed replies after revoked discovery. Time-travel queries require future replay infrastructure.
- `9655f59` uses the read-only [stock bars POST](https://developer.webull.com/apis/docs/reference/historical-bars/) and the [minute-bar FAQ](https://developer.webull.com/apis/docs/market-data-api/faq/). The SDK 3.1.3 setter drops false, so the request adds the boolean body parameter directly. The runtime checks matching stock identity, unadjusted RTH M1 OHLCV, UTC alignment, request-start finality and contiguous session coverage. Late, missing or conflicting bars withhold the series. It retains 256 bars with receipt, availability and generation. Gaps erase state. Option shortlist changes do not erase independent stock history. Exact request and synthetic concrete-adapter tests cover this path.

### Outstanding production gates

- `bc252f1` adds `.venv/bin/python -m optionsbeta.market_data.probe --authorize-read production --local-env --stock AAPL --regular-session --verify-in-app`. Run from the checkout only with an owner present for one app approval and exclusive app-key use. The guard refuses before credential access outside the reviewed session or with ten minutes or less remaining. After authentication the probe runs the actual supervised service for 130 one-second samples, attempts a controlled disconnect halfway, and measures decision pairs before and after a new generation. It reports counts, latency and age quantiles, queue pressure, failures, rolling peak, quota margin and complete candle depth. No raw data or tokens are logged. The [session enumeration](https://developer.webull.com/apis/docs/market-data-api/enumerations/) is checked conservatively. Verify the actual MQTT RTH field during the session.
- **Regular-session evidence is pending.** The US regular session had ended before these checks. No integrated production readiness, sustainable production capacity, or recovered fresh pair is claimed. The offline exercise and the actual after-hours endpoint checks are distinct.
- [Webull permissions](https://developer.webull.com/apis/docs/market-data-api/overview/) require separate OpenAPI non-display Nasdaq Basic or TotalView for stocks and OPRA Real-Time Non-Display for option quotations and last sales. Successful reads establish access only. Verify the exact active products in My Permission and obtain the applicable Webull and exchange subscriber terms for retention, internal replay, derived use and redistribution. The public API references do not establish these account-specific rights. Keep persistent collection disabled.
- [Option ticks](https://developer.webull.com/apis/docs/reference/option-tick/) are executed trades. [Option history](https://developer.webull.com/apis/docs/reference/option-historical-bars/) supplies bars. Neither provides a historical executable book. No verified as-of chain or historical bid/ask interface was established. Realistic fill validation remains blocked without licensed contemporaneous quotes and chain membership. No Phase 3, merge or live activation.

### Local reproduction

- With `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache`, ran `uv sync --extra dev --locked --python 3.12.13`, `uv lock --check --python 3.12.13`, `uv pip check` and `uv run --locked pytest -q`. All passed, 39 resolved and 38 installed packages compatible, 123 tests passed. One existing Paho 1.6.1 TLS deprecation warning. Webull SDK 3.1.3, protobuf 5.29.6 and requests 2.34.2 unchanged. No added dependencies.
- `uv run --locked python -m optionsbeta.market_data.probe` returned disabled. Config assertions checked offline replay, mock broker, settled cash, no leverage, one position, 5% trade and daily-loss caps, long calls and puts only, no overnight exposure, disabled submission and live mode. Configuration matches main. `git diff --check origin/main`, `git diff --cached --check`, `git check-ignore .env` and `.venv/bin/python scripts/scan.py` cover whitespace, local credentials exclusion and heuristic index/history scans. Review final CI results on the PR.

## Earlier Phase 2 review candidate — 2026-12-14

Branch `phase-02-market-data`, [draft PR #2](https://github.com/heyronith/options/pull/2). Synchronized with origin at `c91b799` before editing. Both PR checkpoint comments were reviewed. Neither was an independent approval. The approved architecture remains Webull-only. During this task the owner authorized authenticated read-only market-data validation. No paid subscriptions, account changes, order operations, live mode or persistent capture.

### Implementation record

- **2A** — `937afd5` added explicit membership, strict standard contracts, bounded quote/candle histories, positive two-sided books, failure watermarks, source and receipt cutoffs, contract association, freshness and synchronization. The old tests now explicitly construct complete synthetic books and admit contracts. Targeted primitives suite passed 8 tests.
- **2B** — `9fa55d7` added a typed allowlist of real v3 SDK requests, finite worker slots, cancellation isolation, response cleanup and sanitized failures. SDK and broker tests passed 17 tests at that point. The actual SDK reads use request-level timeouts and disabled automatic retries. The owner supplies a single environment and budget instance.
- **2C** — `3c400a5` added the SDK thread bridge, actual protobuf decoding, receipt stamping, generation isolation, acknowledgement, recovery, capped backoff, gaps and invalidation on any exit. Targeted stream suites passed 8 tests. A later check added a watchdog per symbol, including when other books keep updating.
- **2D** — `f03e671` added bounded atomic discovery, DTE filtering in New York calendar days, deduplication and shortlisting. Discovery and SDK suites passed 25 tests. The public HTML initially appeared to omit the schema. Inspection of the first-party rendered [contract reference](https://developer.webull.com/apis/docs/reference/option-contract-list/) asset `a5882931.82551d82.js` established the data array, pagination key, status, style, multiplier and deliverables. Added the production mapping, including OCC symbol consistency checks, in the subsequent probe work. Exact expiration time and tick size remain independent inputs. A date and penny-program flag are insufficient. Without verified terms no production contract can enter decision state.
- **2E** — `13b0538` integrated adaptive polling, stale or missing suppression, generation checks, one outstanding batch, age and skew checks, per-endpoint rolling windows and bounded metrics. Every fourth batch rotates one due slot, including under sustained liquid demand. Polling, primitives and broker tests passed 21 tests. The first headroom test selected 90%, leaving zero slots for a local six-request configuration guard. The test now uses 80% and verifies exhaustion without weakening capacity checks.
- **2F** — `bfe74ce` added the opt-in aggregate probe, later extended to separate sandbox and production hosts and owner-only local files. Probe, SDK, discovery and MQTT suites passed 31 tests at that point. The pinned stream initializer ordinarily checks configuration and can create and save access tokens. The probe makes the configuration GET explicitly and rejects ambiguous configurations. When two-factor authentication is required, an extra opt-in allows one in-memory [Webull login challenge](https://developer.webull.com/apis/docs/authentication/token/) and verification checks bounded by 295 seconds. No SDK token file is read or written. The probe disables SDK logging and SDK reconnect, and uses the HTTP subscription solely for market data. This is a version-specific SDK hook to recheck before upgrading.
- **2G** — `6a639ec` added the TaskGroup runtime, fresh HTTP depth plus MQTT recovery, option discovery, position-aware updates, immutable views, fail-closed shutdown and repeatable integration tests. The first shutdown test expected an extra wait_for task. Python 3.12 ran it inline, so the assertion now requires only the current task to remain. Both Actions runs passed at this intermediate head. The final test also drives actual SDK request objects and message decoding through the whole runtime with synthetic data.

### Sources and limits

- [Webull rate limits](https://developer.webull.com/apis/docs/rate-limits/) specify per-app, per-endpoint quotas. The stock snapshot, stock depth, option snapshots and option bars have 30 sandbox or 300 production requests per minute. Contracts have 30 or 60. Subscription uses the more conservative 30 or 60 listing. Authentication challenge and status checks each have a 10 per 10-second window. The internal configuration check uses a local maximum of six per minute before headroom. No published config quota was assumed. [Permissions and FAQ](https://developer.webull.com/apis/docs/market-data-api/faq/) distinguish OpenAPI Nasdaq stock and OPRA option entitlements and describe delayed data and missing replay. Access does not establish retention or redistribution rights. These remain unresolved. No vendor payloads are stored in the project.
- [SDK guide and hosts](https://developer.webull.com/apis/docs/market-data-api/getting-started/), [stream format](https://developer.webull.com/apis/docs/market-data-api/data-streaming-api/), [stock depth](https://developer.webull.com/apis/docs/reference/quotes/), [option snapshots](https://developer.webull.com/apis/docs/reference/option-snapshot/) and [option bars](https://developer.webull.com/apis/docs/reference/option-historical-bars/) checked against installed SDK 3.1.3. Stock depth and option quote time use UTC epoch ms. MQTT Basic time is the provider message time. Queue and request intervals use monotonic ns. Option history provides bars, no historical executable books. Numerical and latency settings are experimental. The full system may remain degraded when demand exceeds available quota.
- No additional runtime dependency or architecture change. CPython 3.12.13, Apache-2.0 Webull SDK 3.1.3, Paho MQTT 1.6.1, protobuf 5.29.6 and requests 2.34.2 in the existing lock. The installed Paho client triggers a Python TLS protocol deprecation warning on construction. TLS remains enabled. The SDK owns blocking I/O. Native calls cannot be forcibly stopped and use bounded worker admission, network deadlines and explicit cleanup failure.

### Reproduction and validation

Run from the repository root with `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache` in this workspace. The checkout initially passed 59 tests.

- `uv sync --extra dev --locked --python 3.12.13`, `uv lock --check --python 3.12.13` and `uv pip check` passed. The lock resolved 39 packages and 38 installed packages checked compatible.
- `uv run --locked pytest -q` passed 112 tests with one Paho TLS deprecation warning. `uv run --locked python -m optionsbeta.market_data.probe` returned disabled. Loaded `config/system.yaml` and asserted mock offline replay, 5% trade and daily caps, mandatory settled cash, one position, long calls and puts only, no leverage/overnight, and disabled orders/live mode. No risk settings changed.
- `uv run --locked python scripts/measure_synthetic.py` measured 10,000 synthetic single-book protobuf decodes, normalizations and state writes after 100 warmups. One local run measured p50 5,666 ns, p95 5,875 ns and p99 7,000 ns. This excludes sockets, callback queues, polling, scheduling and application load.
- `git diff --check origin/main...HEAD`, `git diff --cached --check`, `.venv/bin/python scripts/scan.py` and `git check-ignore .env` check whitespace, indexed files, reachable historical blobs and messages, secret patterns, binaries, restricted artifact names and synthetic fixture labeling. The scan is heuristic and supplements inspection. The local file is ignored. No secrets, account identifiers or market observations belong in Git.

### Authenticated validation and review gate

- The first local attempt found an empty private file and stopped before network access. After the owner saved the production credentials, Webull accepted the signed configuration query. The initial diagnostic refused a token-required configuration. The updated probe used the SDK's login and check requests with one in-memory challenge and a bounded verification window. The request reached pending status, but the probe did not receive an active session before the deadline. A timeout does not establish an entitlement denial.
- With the owner ready for a second request, the app verified an in-memory session. A single production AAPL probe after the regular close validated stock snapshot and one-level depth fields. The depth was 7.414 seconds old. The chain returned 3,596 records across 18 pages with no repeated IDs. All 3,596 had the ten fields counted by the presence check, which does not validate their values. All were excluded because independent expiration-time and tick-size evidence was absent. A diagnostic listed call was used only to check data access. Three sequential option responses took 100.247, 104.584 and 103.725 ms (SDK through normalization), 308.647 ms total including loop overhead. The observed burst rate was 9.72 samples/s, not a sustainable rate. Provider quote age increased from 224.069 to 224.277 seconds. None passed the two-second freshness gate. Market access during this probe cannot establish real-time licensing, permission to retain data, or regular-session performance.
- The first verified run received a subscription acknowledgement and successful history HTTP response, but the stream and historical bar validators both reported malformed data. No books or bars were saved. The installed 3.1.3 `NoticeDecoder` confirms status type 1001 and permission preemption type 1002. The follow-up adapter handles explicit zero-drop status separately and fails closed on losses or preemption. Allowlisted diagnostic checks report field presence and identity matches without logging payloads.
- **Follow-up production result** — The owner approved one additional challenge. After app verification the probe received a subscription acknowledgement, one status notice and a valid MQTT quote matching both the stock symbol and snapshot ID. Its Basic timestamp was 1.584 ms behind the local probe clock when sampled. This is a single observed age, not one-way transport latency. The HTTP depth was 5.727 seconds old. Discovery again counted 3,596 entries over 18 pages with no duplicates. The option calls took 101.281, 110.927 and 120.746 ms, with quote ages of 379.668 to 379.900 seconds. Both probes ran after the regular close. No fresh production pair or continuous healthy session was demonstrated.
- The option M1 bars query returned a top-level array with one matching contract group and 200 entries in its result array. The first row had OHLCV and an offset-aware ISO time. The [published reference](https://developer.webull.com/apis/docs/reference/option-historical-bars/) specifies an extra outer result object, so the original parser rejected the bare array. Both shapes now have offline tests, including a synthetic 200-bar batch, duplicate times, mismatched identities and malformed prices. The corrected parser has not been rerun on an authenticated response. No samples were retained for offline reprocessing. Time span, completeness of all rows and longer historical lookbacks remain unverified.
- Reproduction with the owner's explicit approval only: `.venv/bin/python -m optionsbeta.market_data.probe --authorize-read production --local-env --stock AAPL --samples 3 --verify-in-app`. The local file remains ignored. Avoid reissuing unverified login requests. No credentials, identifiers or provider payloads are included in these results.
- The final offline regression cases bound the number of pending login polls under a virtual clock and confirm readiness is revoked after an empty option batch until a synchronized replacement arrives. A transient polling failure now suppresses the previous book immediately, including during retry backoff. Both Actions events passed at `916a015` and `a82135b`. The PR links the final head checks. The offline subsystem is ready for independent technical review. Phase 2 remains open. Follow up with authorized regular-session freshness and quota measurements, bar validation, contract terms and entitlement/usage evidence. No merge or Phase 3 without independent acceptance and explicit owner authorization.

## Historical checkpoints

The entries below record earlier scopes and results. The review candidate above supersedes their status and permission statements.

## Phase 2 start — 2026-12-14

- Independent review accepted Phase 0/1 at `da63945a0239be8f689dd4a3b47b7696230928af`. The owner authorized merge; PR #1 merged as `40d63488f51a348510e690c3e4f77c3a331459c9`. Phase 2 branch: `phase-02-market-data`.
- Owner approved Webull exclusively: equity MQTT and prioritized option HTTP snapshots, no alternative providers or new paid subscriptions. No permission was given to access credentials or send authenticated requests.
- Current official [streaming guide](https://developer.webull.com/apis/docs/market-data-api/data-streaming-api/) lists equities but not options. The [SDK guide](https://developer.webull.com/apis/docs/market-data-api/getting-started/) documents `DataStreamingClient`, callbacks, `subscribe` and `connect_and_loop_forever`. The [FAQ](https://developer.webull.com/apis/docs/market-data-api/faq/) says reconnect requires resubscription and missed messages are not replayed. Option [snapshot documentation](https://developer.webull.com/apis/docs/reference/option-snapshot/) defines `quote_time` as the bid/ask update time, distinct from response latency, and limits batches to 20 symbols. [Permissions](https://developer.webull.com/apis/docs/market-data-api/overview/) list OpenAPI equity and OPRA non-display permissions; the owner reports existing access, but exact entitlements, rights and retention remain unverified.
- Phase 2 implementation, SDK compatibility, authenticated connectivity, historical coverage and latency measurements are not complete. No real data, credentials or orders were accessed. Resume by verifying exact SDK methods and response schemas and implementing the approved components with deterministic fixtures; do not claim completion before acceptance tests and independent review.

### Offline primitives checkpoint

- Follow-up: cancellation now invalidates state and clears buffered quotes, including cancellation during backoff; exponential backoff resets only after a configurable stable period. A deterministic unstable-connection regression was added. `uv run --locked pytest -q`: 59 passed; `uv lock --check --python 3.12.13`: passed. **2C remains incomplete:** SDK transport adapter, decoded equity ingestion, concrete snapshot recovery, connection-generation isolation and comprehensive lifecycle tests remain outstanding. No authenticated requests were made.

- Added an injected async equity transport protocol and a preliminary session loop with bounded queue, explicit overflow, disconnect invalidation, resubscription, recovery callback and capped backoff. A synthetic fake exercises disconnect/recovery; locked suite 58 passed. An initial test run had a non-yielding fake and was interrupted, then fixed. **Phase 2C remains incomplete:** no Webull SDK transport adapter or equity message decoder, no complete lifecycle/overflow/backoff integration coverage, and no verified snapshot recovery implementation. Do not use this scaffold as a live integration.

- Phase 2C–2G acceptance criteria are recorded in IMPLEMENTATION_PLAN.md. A preliminary stream lifecycle tracks disconnected, subscribing and recovered states and an open/closed gap; synthetic regression passed. **2C remains incomplete:** MQTT transport, message normalization, bounded ingestion and automatic reconnect/resubscription are not yet implemented. Full locked test suite at this checkpoint: 57 passed. Do not treat the lifecycle helper as an integration.

- Subsequent guidance verified `Basic.timestamp` as epoch milliseconds and the contract request parameters in the published 3.1.3 wheel. Added exact integer conversion and a request parameter boundary. Installed and locked `webull-openapi-python-sdk==3.1.3` and dependencies on macOS ARM64 / Python 3.12; imports of `DataStreamingClient`, `Instrument`, and `GetOptionContractsRequestV2` passed, and the documented method signatures were inspected without credentials or client initialization. This is not an authenticated connectivity test.
- Fixed as-of selection to reject observations received after the decision cutoff and changed the scheduler's reserved slot to choose the oldest due candidate across all tiers. Seven targeted tests passed, including sustained load across position, liquid and other tiers. These changes are still in progress; actual end-to-end polling, ingestion, reconnection, metadata and connectivity utility are not complete.

- Follow-up SDK verification: downloaded the public `webull-openapi-python-sdk` 3.1.3 wheel, SHA-256 `87ff2af8a7d4a39ae40bde40931a7a37a1bb5367653743ea1572bd79052cbd7b`, matching PyPI. Its `BasicResult` converts `timestamp / 1000` to UTC; its v3 `GetOptionContractsRequestV2` defines the contract-list path and `category`, `underlying_symbols`, and `pagination_key` request fields. Added exact integer epoch-ms conversion and a small request parameter boundary; these do not connect to Webull, page responses, or establish provider timestamp semantics beyond the SDK conversion. The SDK is not yet installed or locked as a runtime dependency.
- Added a lower-priority polling reservation every fourth position-only batch and a deterministic regression. This does not yet establish end-to-end scheduling fairness under real limits, or implement network polling. New tests for timestamp conversion and request parameters pass. Full locked suite: 54 passed; locked sync and lock check passed. No authenticated calls, credentials, real data, or order submission.
- MQTT ingestion, chain discovery pagination and response normalization, polling orchestration, centralized multi-endpoint budgets, reconnect/gap handling, contract metadata validation, read-only connectivity utility, SDK dependency compatibility and deterministic end-to-end integration tests are still outstanding. Unknown provider response fields remain isolated. Draft PR #2 is not ready for review or merge.

- Added a single-owner monotonic rolling-window rate limiter with configurable headroom and a conservative full-window startup delay; a bounded priority scheduler; and bounded quote/candle storage with duplicate, conflict, out-of-order and future detection plus freshness/skew checks. These are independent primitives, not a connected ingestion pipeline. Scheduler fairness, network failure orchestration, multi-endpoint centralized budgets, gap lifecycle and metadata validation remain to be implemented.
- Webull's [published stream definition](https://developer.webull.com/apis/docs/market-data-api/data-streaming-api/) describes `Basic.timestamp` as a string without specifying its unit; the SDK wheel evidence above establishes milliseconds. The currently rendered [contract-list reference](https://developer.webull.com/apis/docs/reference/option-contract-list/) omits response fields. SDK source confirms `DataStreamingClient.subscribe(symbols, category, sub_types, depth=None, overnight_required=None)`, but SDK installation/import and callback payload compatibility are unverified. No authenticated requests were made.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv sync --extra dev --locked` and `uv run --locked pytest -q`: 51 passed. An initial sandboxed rebuild failed due to DNS access; rerunning the locked sync with approved network access succeeded. No real connectivity, performance, data rights or retention validation performed. Draft PR #2 remains incomplete and must not be merged.

Status: Phase 0 audit complete; Phase 1 scaffold complete. No brokerage account access, credentials, real market data, model benchmark, historical performance evaluation, order submission, or live trading has occurred.

## Phase 0 audit

The compatibility/API audit and sources are recorded in [PHASE0_AUDIT.md](PHASE0_AUDIT.md). Critical architectural findings:

- The reviewed Webull public market stream lists stocks, ETFs, futures, crypto and event contracts, but not options. Option snapshots are documented as HTTP requests with a 20-symbol cap; history provides trades and OHLCV, not historical bid/ask quotes and displayed sizes. This does not support the proposed streamed option quote hot path or realistic quote-based historical fill validation.
- Webull OpenAPI option data requires an approved/funded account and a separate OPRA real-time non-display entitlement. The user's entitlement, cost, permissions, and data-use rights are unverified.
- The public option contract listing schema did not expose enough reviewed detail to validate adjusted deliverables, multiplier, exercise and settlement fields. Contract ingestion must fail closed until this is verified.
- The option snapshot response schema and field names are now confirmed from Webull's published page, but `instrument_id` is optional in its schema; the internal normalizer deliberately rejects records without it to preserve stable contract identity.
- A $100 starting value with a fixed 5% full-premium risk cap means the eligible standard option universe may often be empty. Keep the limit unchanged.
- Local PyTorch/MPS or forecasting-model performance, predictive edge, complete end-to-end latency and trade feasibility are unknown. No performance figures are claimed.

## Phase 1 implementation

- Added a Python 3.12.13 `uv` environment, exact direct pins and hash-locked `uv.lock`. Hatchling is pinned in both the build declaration and development extra so its build dependencies are in the lock.
- Added strict YAML config validation, immutable typed schemas using exact `Decimal` values and UTC nanosecond fields, explicit feature missingness, and conservative partial-data defaults.
- Added an injected system/replay clock, deterministic ordered replay, bounded asynchronous event fan-out, duplicate suppression, explicit backpressure, closed-bus and no-subscriber errors.
- Added a mock broker that accepts only explicitly marked synthetic fixtures, plus a read-only Webull option snapshot normalizer over an injected GET-only protocol. This adapter is tested with a fake transport; no Webull client, credentials or network endpoint were called.
- Added `.env.example` with names only and `.gitignore` rules for secrets, generated environments, data, models and logs. No order submission interface exists; config rejects live mode and any enabled order submission.
- Added README setup/run instructions. When the Phase 1 scaffold was first completed, the local workspace had no `.git` metadata; the GitHub bootstrap for this review is recorded below.

## Validation and environment

- Local runtime observed: macOS 26.5.2 ARM64, CPython 3.12.13; system `python3` still resolves to 3.9.6. The user's M4/24 GB machine specification is treated as supplied context; model/thermal benchmarks were not run.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv sync --extra dev --locked --python 3.12.13` — passed; project built and exact locked dependencies installed.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv lock --check --python 3.12.13` — passed; 17 packages resolved consistently.
- `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv run --locked pytest -q` — passed, 28 tests in 0.10s. Intermediate validation caught a stale enum default and a stale midpoint docstring assertion; both were corrected before the passing run.
- Config smoke check — passed, output `offline_replay mock False False` (mode, broker, order submission, live trading). Read-only surface scan found no POST or order submission methods. `.env` is ignored while `.env.example` remains included.

## GitHub workflow bootstrap and security audit

- Initial state: the local workspace had no `.git` directory or history. The designated GitHub repository was empty, public, defaulted to `main`, and had no branches. A minimal README root commit (`2aaca2a1e417a9af670bfa981b433031d58a6a89`) and a separate read-only CI bootstrap commit (`f707e69b3c5e8331c4d0341513d4d057ce020e9f`) were created on `main` so pull-request validation exists on the default branch.
- Security audit before publishing: inspected the complete project file inventory and searched for private-key blocks, common AWS/GitHub/OpenAI token forms, secret/access-token/account-number assignments and credential-bearing filenames. No credential-pattern matches or private identity files were found. There was no prior local Git history and the GitHub history initially had no commits. The only option-quote fixture is explicitly synthetic; there are no CSV, Parquet, database or external market-data files in the source tree.
- Expanded `.gitignore` for environment files, credential/key material, data/dataset/market-data directories, common market-data formats, databases, models, logs and local build/test artifacts. The `.env.example` names are the only allowed environment-file exception.
- Updated this `AGENTS.md` with the GitHub single-source-of-truth protocol, per-phase branches and pull requests, mandatory independent review, explicit merge/live-trading authorization, security scans, progress records and architecture-approval rules. Added a pull-request template for acceptance, validation, safety, blockers and review.
- Added a minimal-permission GitHub Actions workflow, pinned to immutable action commit SHAs. It runs on `phase-*` branch pushes and pull requests to `main`; it installs the locked environment, checks the lock, asserts offline/risk safety, then runs tests. The first remote push run for implementation commit `9aeb05f2518f328f9e7a4086178286cd7f59742d` completed successfully (run `49352570558`). The later push and pull-request runs also passed; see the review checkpoint below.
- Local `gh auth status` reports the saved CLI token is invalid. GitHub writes were performed through the connected GitHub integration, which confirmed repository push/admin permission; the local `origin` uses the credential-free public HTTPS URL. No GitHub or brokerage token values were read or printed.
- Additional local checks after the workflow changes: 28 tests passed; lock check passed; offline safety assertion passed; Actions YAML parsed successfully with read-only workflow permissions; secret-pattern and data-artifact scans returned no hits.
- Review checkpoint: [PR #1](https://github.com/heyronith/options/pull/1) targets `main` and remains open/unmerged. The changes-required review comment is recorded at [issue comment 7711087305](https://github.com/heyronith/options/pull/1#issuecomment-7711087305); GitHub did not record it as a formal review because it came from the linked PR owner account. Corrections are being pushed for re-review. Do not merge or begin Phase 2 until independent technical review is complete and the user explicitly authorizes the next action.

## Review correction set — 2026-12-14

The review corrections remain on `phase-01-foundation`; no risk constraint or live-trading setting changed.

- **P1 — subscription cancellation:** replaced the two-child-task race in `Subscription.get()` with a single availability event and queue check. Cancellation before `get()` returns leaves the item queued; after return, the caller owns it. Close wakes waiters and queued events still drain. Added cancellation-before-publish, publish/cancel race, waiting-close, and replay-ack receipt tests.
- **P1 — replay clock as-of consistency:** replay now publishes one event and waits for every subscribed handler to acknowledge processing before advancing `ReplayClock`. A replay-session lock serializes producers sharing a clock. Tests use delayed handlers and two subscribers to prove both observe each event's own timestamp and test concurrent producers sharing the clock, with no `sleep(0)` scheduling assumption.
- **P1 — event schema contracts:** immutable event-type/payload and event-type/version registries currently support only version 1. Construction rejects mismatches/unknown versions; serialization revalidates the contract and payload mapping, including objects created through `model_construct()`. New versions require an explicit migration/compatibility change and test. Added mismatch, unsupported-version, serialization-invalid, and round-trip regression tests.
- **P2 — replay backpressure/failure behavior:** replay's acknowledgement barrier bounds in-flight events, so replay longer than queue capacity works with active consumers and a stalled consumer intentionally pauses the clock. Backpressure/no-subscriber failures occur before enqueue; the clock remains at the attempted event time and the same event can be retried after recovery. A subscriber closing after enqueue fails that event; it cannot be retried on the same bus. Added long-replay, genuinely stalled-consumer, pre-enqueue backpressure/retry, and post-enqueue subscriber-close tests.
- **P2 — Webull snapshot coverage and identity:** empty/partial provider batches for non-empty requests now raise `IncompleteSnapshotBatchError` with requested symbols, missing symbols, and the valid returned quotes. The adapter never caches quotes, so it cannot carry forward a missing quote or refresh its age. Duplicate instrument IDs, symbol-to-ID changes, ID-to-symbol changes, and fractional millisecond timestamps fail closed. Identity is committed only after a complete batch. Added empty/partial-after-complete, identity, duplicate-ID, and fractional timestamp regressions.
- **P2 — configuration normalization/uniqueness:** ticker names are uppercased before uniqueness checks; a `SafeLoader` subclass rejects duplicate YAML mapping keys at every level; configured forecast horizons must be multiples of the candle interval. Added negative tests for `SPY`/`spy`, duplicate YAML keys, and misaligned horizons.
- **Architecture gate retained:** the published Webull stream still does not document option events; option snapshots are rate-limited HTTP calls (300 requests/minute production, 30/minute sandbox; 20 symbols/request). Before Phase 2, obtain owner approval for either a bounded snapshot-polling research scope or an alternative entitled feed, with freshness, coverage, priority, retry and rate-limit budgets. Historical bid/ask coverage and data rights remain unverified; no quote-history-based fill validation or trading edge is claimed.
- **Validation on the corrected tree:** `UV_CACHE_DIR=/private/tmp/optionsbeta-uv-cache uv sync --extra dev --locked` — passed; `uv lock --check --python 3.12.13` — passed; offline/mock/risk safety assertions — passed; `uv run --locked pytest -q` — **45 passed**. No dependency versions or lock entries changed.
- Await independent re-review on the pushed correction commit. Keep PR #1 open, do not merge and do not start Phase 2.

## Independent re-review corrections

- Producer cancellation and subscriber failure now invalidate the replay bus and clock; recovery requires a fresh bus and clock from a reconciled checkpoint. Ordinary publishing cannot bypass a pending replay barrier, and session failure is independent of dedupe eviction. Pre-enqueue backpressure remains retryable.
- Removed the duplicate test definition. Added bounded cancellation and subscriber-failure regressions, including a dedupe capacity of one and attempted ordinary publishing. Full locked suite: 47 passed. Lock validation and offline safety checks passed.
- Phase 3 must add a canonical event-type/version dispatcher for mixed-event deserialization before storage integration. Re-review remains pending; no merge or Phase 2 work is authorized.

## Remaining blockers and next steps

Do not begin a live or paper execution loop until Phase 2 verifies data interfaces and the missing option stream/quote history blocker is resolved or scope is explicitly redesigned. Next gated work is Phase 2 market-data ingestion, buffers, chain discovery, rate limiting and stale-data handling, using only verified read-only interfaces and clearly labeled fixtures. Later phases remain unstarted.

Before collecting or evaluating real options data, verify account eligibility, OPRA non-display permissions, price, retention/data-use rights and historical quote/chain coverage. Verify complete contract metadata and SDK behavior without introducing secrets. Without historical quotes, do not claim executable fills, edge, or strategy performance from option bars or trade prints.

No live activation is enabled or authorized. No live orders, real account access, invented fills, or fabricated market observations have been used.
