# Real-data operator runbook

Defaults stay offline/mock. Dashboard does not auto-start. Live orders stay unreachable. Authenticated Webull access requires later independent activation review and explicit per-session owner authorization. Gated `--gated` modes use labeled test doubles and are not genuine Webull observations.

## Commands

```bash
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator readiness
uv run --locked --extra dashboard python -m optionsbeta.operator dashboard
uv run --locked --extra storage python -m optionsbeta.operator entitlement --authorize-metadata-only
uv run --locked --extra storage --extra forecast --extra pricing python -m optionsbeta.operator warmup --authorize-read-only
uv run --locked --extra storage --extra forecast --extra pricing python -m optionsbeta.operator preflight --authorize-read-only
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator paper
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator paper --gated
uv run --locked --extra dashboard python -m optionsbeta.operator stop
uv run --locked --extra dashboard python -m optionsbeta.operator emergency
uv run --locked --extra storage python -m optionsbeta.operator recover
uv run --locked --extra storage python -m optionsbeta.operator report
```

Exact bounded authorization requirements for Webull entitlement metadata and subsequent market-data preflight are in [AUTHORIZED_WEBULL_PREFLIGHT.md](AUTHORIZED_WEBULL_PREFLIGHT.md).

The accepted fixture dashboard remains:

```bash
uv run --locked --extra dashboard python -m optionsbeta.dashboard
```

## Runtime

- `RealRuntimeOwner` reuses the accepted `FixtureRuntimeOwner` admission, quote/clock/stop pump, persist-before-effect, and recovery latch.
- `WebullReadOnlySource` uses the existing read-only client and `WebullReadOnlyAdapter`. Offline tests inject a fake GET transport at that adapter interface.
- Genuine samples bind the frozen five-contract shortlist, one paired clock domain (`real-operator`), context 256, and per-contract monotone observation histories. Held-contract quotes are prioritized. Decision cycles carry all available shortlist candidates into the accepted tie-break.
- `entitlement` is a separately authorized metadata-only probe. It does not require a permission verdict and does not sample quotes.
- A bounded source pump samples admitted frames into the owner quote and frame queues. Source faults are signaled onto the owner thread. Session authorization is re-checked continuously.
- Operator `stop`, `emergency`, `recover`, and `report` talk to the live owner through authenticated loopback dashboard IPC and report the actual acknowledgement. `recover` asks the owner to reconcile the session and reports the actual reconciled/recovery state. An unavailable owner is NO-GO. Genuine sessions use `.local/real-operator`; gated doubles use `.local/gated-operator`.
- Discovery preflight can discover a five-contract shortlist without a pre-frozen list, then freeze before paper. Market-data preflight writes a digest-bound load/health report only after processing permission is established. Scope does not auto-roll. After the reviewed 2026-12-18 AAPL monthly expires or changes, G5 review is required before the next dated monthly.

## Retention

The requested paper path is `no_market_data_retention`: read-only Webull, transient RAM market inputs and forecasts, internal paper simulation, no quote/bar/derived persistence, no raw logs, no R2. Owner attestation is recorded as attestation and is not accepted G1 evidence. G1 still gates real persistence. Transient processing permission and minimum durable operational-record permission are not independently established from local machine-readable entitlement metadata in this engineering pass, so genuine execution remains NO-GO. No licensing documents are requested here.

## Gates

- `readiness` / `report` derive GO/NO-GO from the current SHA, dated scope, frozen shortlist, verified inputs, session authorization, independent review artifact, preflight report, retention evaluation, and committed safety defaults. Satisfied local gates are omitted from blockers. The current packet is NO-GO.
- Genuine `dashboard` binds verified fees/rates/dividends. It does not substitute synthetic fees.
- `warmup` and `preflight` require `--authorize-read-only`. Discovery does not require a pre-frozen shortlist.
- `paper` starts a genuine session only when readiness is GO. `paper --gated` starts the labeled offline paper runtime.
- Real persistence stays default-deny. Capture-mode exact replay is available only when market sidecars are permitted. No-retention mode reports market-data replay unavailable and verifies operational recovery from permitted records.
- Gated `--gated` paper/dashboard modes use labeled `gated_test_double` frames restamped to the current sample clock. Those frames are not genuine Webull observations. Frozen ReplayClock tests keep the reviewed 2026-12-14 session window against the dated 2026-12-18 expiry so remaining-time scoring matches the accepted fixture scenario without loosening policy.

## Session authorization file

Store outside git. Required fields: marker `OPTIONSBETA_SESSION_AUTHORIZATION`, `session_id`, `mode` (`read_only_preflight` or `paper_session`), `scope` (`aapl_rule_v1_0_14_dte`), `expires_utc`, `owner_statement`. Set `OPTIONSBETA_SESSION_AUTHORIZATION_PATH`. Prefer a distinct `OPTIONSBETA_PAPER_AUTHORIZATION_PATH` for paper handoff.

## Verified inputs file

Store outside git. Required fields: `fee_version`, `fee_per_contract_open`, `fee_per_contract_close`, `rate_assumption_version`, `risk_free_rate`, `dividend_assumption_version`, `dividend_schedule_kind`, `dividend_yield`. Unknown values reject. Set `OPTIONSBETA_VERIFIED_INPUTS_PATH`.

## Other outside-git artifacts

- Frozen shortlist: `OPTIONSBETA_SHORTLIST_PATH`
- Independent activation review ACCEPT for the exact SHA: `OPTIONSBETA_ACTIVATION_REVIEW_PATH`
- Authenticated preflight load/health report: `OPTIONSBETA_PREFLIGHT_REPORT_PATH`
- Optional owner attestation, recorded as attestation only: `OPTIONSBETA_OWNER_ATTESTATION_PATH`
- Retention mode: `OPTIONSBETA_RETENTION_MODE` (`no_market_data_retention` default)

## Financial limits

Simulated `$100`, 5% full-premium-plus-round-trip cap, 5% daily loss cap, one pending/open position, settled cash, long single-leg calls/puts only, no overnight, no leverage, no short options, no forced trades. Zero trades is valid.
