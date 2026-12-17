# Real-data operator runbook

Defaults stay offline/mock. Dashboard does not auto-start. Live orders stay unreachable. Authenticated Webull access requires later independent activation review and explicit per-session owner authorization.

## Commands

```bash
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator readiness
uv run --locked --extra dashboard python -m optionsbeta.operator dashboard
uv run --locked --extra storage --extra forecast --extra pricing python -m optionsbeta.operator warmup
uv run --locked --extra storage --extra forecast --extra pricing python -m optionsbeta.operator preflight --authorize-read-only
uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator paper
uv run --locked --extra dashboard python -m optionsbeta.operator stop
uv run --locked --extra dashboard python -m optionsbeta.operator emergency
uv run --locked --extra storage python -m optionsbeta.operator recover
uv run --locked --extra storage python -m optionsbeta.operator report
```

The accepted fixture dashboard remains:

```bash
uv run --locked --extra dashboard python -m optionsbeta.dashboard
```

## Gates

- `readiness` / `report` emit one GO/NO-GO packet. The current packet is NO-GO.
- `dashboard` starts `RealRuntimeOwner` in shadow, paper routing off, collection off. Missing vendor fields stay NOT_READY.
- `warmup`, `preflight`, and `paper` refuse without dated scope, frozen five-contract shortlist, verified fees/rate/dividends, and the matching session authorization file.
- `preflight` additionally requires `--authorize-read-only`.
- Real persistence stays default-deny without recorded G1 evidence.
- Gated adapter tests use labeled `gated_test_double` frames. Those frames are not genuine Webull observations.

## Session authorization file

Store outside git. Required fields: marker `OPTIONSBETA_SESSION_AUTHORIZATION`, `session_id`, `mode` (`read_only_preflight` or `paper_session`), `scope` (`dated_aapl_monthly_20261218`), `expires_utc`, `owner_statement`. Set `OPTIONSBETA_SESSION_AUTHORIZATION_PATH`.

## Verified inputs file

Store outside git. Required fields: `fee_version`, `fee_per_contract_open`, `fee_per_contract_close`, `rate_assumption_version`, `risk_free_rate`, `dividend_assumption_version`, `dividend_schedule_kind`, `dividend_yield`. Unknown values reject. Set `OPTIONSBETA_VERIFIED_INPUTS_PATH`.

## Frozen shortlist

After an authorized read-only discovery, write exactly five OCC symbols, one per line, outside git. Set `OPTIONSBETA_SHORTLIST_PATH`. Do not auto-roll. If the dated AAPL 2026-12-18 monthly scope expires or changes, G5 review is required.

## Financial limits

Simulated `$100`, 5% full-premium-plus-round-trip cap, 5% daily loss cap, one pending/open position, settled cash, long single-leg calls/puts only, no overnight, no leverage, no short options, no forced trades. Zero trades is valid.
