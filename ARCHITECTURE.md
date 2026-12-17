# Quantitative Options Scalping Engine — V1 architecture

Phases 0–1 are reviewed. Phase 2 is closed as a **scoped observational Webull ingestion foundation** (merged PR #2; not live-execution or fill certification). Phase 3 synthetic foundation (3A–3D, PR #5) and G2 synthetic R2 (3F-synth, PR #8) are merged and default-disabled. The owner authorization of 2026-12-16 reopens 3E and 3F-real for planning and later gated engineering, using prospective Webull observations instead of purchased historical quotes. G1 is not marked satisfied until the evidence-file contract is recorded and independently reviewed; missing G1 fields block activation, not fixture engineering. Phase 4 synthetic forecasting is independently accepted and merged (PR #10, merge `0c50618`). Phase 5 plan is independently accepted and merged (PR #12, merge `0aef851`). Phase 5 synthetic pricing/scenario implementation is independently accepted at [PR #13 comment 7782814596](https://github.com/heyronith/options/pull/13#issuecomment-7782814596) and merged (`994f021`) after owner approval of CRR, V1 cash-ex-date eligibility, and exclusive single-process writer/catalog ownership. Pricing stays default-disabled. Accepted forecasting and pricing algorithms are not reopened. The consolidated remaining-architecture plan head was independently accepted at [PR #18 comment 7791479406](https://github.com/heyronith/options/pull/18#issuecomment-7791479406) and merged as `a4e76e4`. The owner adopted `research_paper_v1` as the initial unpromoted paper-trading policy and authorized remaining engineering subject to independent acceptance. Workstream A fixture engineering is submitted for independent review. Phase 6 engineering is submitted stacked on that ownership. G1 remains unsatisfied. Collection, real persistence, R2, orders, and Phase 7/8 stay closed until their gates pass. Historical BBO/as-of, provider currency uncertainty, wider contract scope, sustained reliability and live risk monitoring remain mandatory carry-forward gates — see [PROGRESS.md](PROGRESS.md), [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md), and [docs/OWNER_AUTHORIZATION_2026-12-16.md](docs/OWNER_AUTHORIZATION_2026-12-16.md). Objective: evaluate short-lived, cost-adjusted statistical opportunities in options across configurable tickers and expirations, while adapting to capital and preserving strict risk controls. Initial $100 is a paper/research starting balance, not a performance target. No obligation to trade. No overnight exposure intended; liquidation cannot be guaranteed. Runtime is deterministic software and statistical models, not agents.

## 1. Stack and boundaries
Python (prefer 3.12 if compatibility verified), asyncio, Pydantic, NumPy, PyTorch, official Webull SDK, Kronos-mini/small/base, Chronos-2, Chronos-3 Small/Base/Large without text steering, OpenGreeks, QuantLib, SQLite, PyArrow/Parquet, DuckDB, pytest. Verify versions, weight licenses, dependencies, ARM64/MPS/CPU compatibility and actual APIs. Repositories: https://github.com/shiyu-coder/Kronos ; https://github.com/amazon-science/chronos-forecasting ; https://huggingface.co/amazon/chronos-2 ; https://github.com/marketcalls/opengreeks ; https://www.quantlib.org/ ; https://developer.webull.com/ . These are candidate integrations, not guaranteed interoperable or profitable. Use free local components; broker data entitlements, storage permissions and trading fees are separate. NautilusTrader deferred; custom order management is a significant engineering burden.

## 2. Architecture and runtime flow

### Phase 2 approved provider decision

Webull is the exclusive provider. Authenticated read-only validation established a scoped observational foundation (December 14–15, 2026). No trading, paid subscriptions, account mutations or persistent real market-data collection are authorized. The default configuration remains offline with the mock broker. See [PROGRESS.md](PROGRESS.md) for what has actually been validated and which gates remain open.

#### Phase 2 data flow

- `MarketRuntime` supervises discovery, MQTT, snapshot polling and minute-bar ingestion on one asyncio loop. `snapshot(option_symbol)` samples the clock once and returns an immutable current decision view or None. An explicit time must equal that sample exactly. The view carries cutoff, stream generation, state generation and polling revision. The buffers cannot reconstruct prior decisions. `transport_status` reports ingestion health, `status` additionally requires a usable pair, and each snapshot checks its own pair. Candle coverage is separate. No order interface is present.
- `sdk.WebullHTTP` constructs allowlisted v3 SDK requests and runs synchronous SDK and JSON work in a fixed pool. Timed-out operations retain their slots until termination. They cannot update state. Connection and read timeouts bound normal network stalls. Python cannot forcibly kill a blocked native thread. Cleanup timeout is a failure and prevents silent restart.
- `mqtt.MQTT` creates one fresh client and thread bridge per generation. The bridge bounds the inbox before scheduling callbacks onto the loop. The SDK reports subscription acceptance through its success callback for the HTTP subscription. Status notices with an explicit zero drop count do not constitute quotes. Loss, permission preemption and malformed notices invalidate the session. Each symbol must then have a validated HTTP stock snapshot, fresh one-level depth and a fresh matching MQTT book. A snapshot trade price cannot seed a bid or ask. Reconnect resubscribes with capped exponential delays from 1 to 30 seconds and resets after 60 stable seconds. Gap history retains the last 128 closures. A 20-second warmup deadline bounds queued pre-snapshot traffic. After recovery the transport watchdog times out after 20 seconds without an equity message. A silent individual instrument ages out at two seconds independently. Missing, mismatched or untrustworthy identities, protocol failures, reported drops, overflow and disconnects still fence the connection. Invalidation discards quote and candle buffers, and invalidates pending poll results. Nothing reconstructs missed observations.
- A one-sided, crossed, stale, future-dated or conflicting book with a known identity blocks the affected instrument. A valid strictly newer BBO is required. The thread bridge flags queued decoded defects before the loop handles them. Rejected books never become observations. Pre-snapshot messages older than the recovery watermark are discarded. HTTP depth quality gets at most three budgeted attempts per recovery. Quotes from unaffected stocks and independently verified candles survive local book errors.
- Stream diagnostics maintain cumulative fixed-key counters and a 16-generation history. Signed MQTT timestamp ages and callback-to-loop lag distributions use the last 8,192 observations. Transport establishment, fresh instrument state and synchronized pair availability are separate signals. No credentials, payloads, symbols or instrument IDs enter the diagnostic journal.
- `MarketState` keeps eight observations per instrument. Temporal validity distinguishes quote-change time (`quote.timestamp_ns` / Webull option `quote_time` or MQTT `Basic.timestamp`), HTTP request start (`requested_ns`), receipt, processing availability, and provider-confirmed as-of (unavailable for Webull option snapshots). Observation freshness uses conservative retrieval age on paired UTC and monotonic clocks: HTTP request-start age, otherwise stream receipt. Real Webull sources require monotonic provenance. Processing availability never makes a delayed observation appear fresh. MQTT ingest still bounds provider-event lag. Source stamps may lead local receipt/now by at most 150 ms (justified clock uncertainty); beyond that they are rejected as future without rewriting timestamps. ContinuityGuard tracks owner-loop current samples only; receipt-to-processing and HTTP request/receipt use independent paired-elapsed checks so queued older messages are not treated as wall reversal. Host discontinuity invalidates state, fences in-flight work and forces stream recovery. Identical BBO and quote-change time on a new validated HTTP request is a reobservation: source timestamps are preserved; request/receipt provenance refreshes. Stream retransmissions without a newer request remain duplicates; MQTT observations cannot carry request timestamps. Production pairs require retrieval and quote-change stamps in the current regular session with effective, non-expired terms. Candidate decision/`snapshot` pairs require observational freshness ≤ 2 s and observational skew ≤ 1 s plus transport health. Quote-change age/skew (2 s / 1 s) remain diagnostic-only via `measure().event_time` / `strict_event_time_view` and are not provider-confirmed as-of. Public views remain current-only. `measure()` captures one paired cutoff for dual-mode sampling without external equality gates. Observational validity is not a claim of executable currency. Last trade, volume, open interest, IV and Greeks remain unavailable in these views. A missing or conflicting book remains suppressed until a newer valid quote-change arrives.
- `CandleIngestor` requests 390 unadjusted Webull RTH stock M1 bars per symbol after recovery and just after each minute boundary. It validates UTC minute starts, OHLCV, symbol and stock ID, discards intervals open at request start, and requires every elapsed minute of today's session. Gaps and conflicting revisions fail closed. Only the last 256 complete bars are retained with session, provider, receipt, availability and stock generation. `candles(symbol)` returns an empty tuple until the last complete minute is covered. A stale tail, failed refresh or disconnect cannot supply a current series. No quote-derived bars or fills.
- Discovery validates paginated responses atomically, with 100 pages and 25,000 rows maximum. Only absence of the Webull pagination key indicates completion. Token loops and identity conflicts fail the refresh. DTE uses New York dates. The dated resolver covers only the December 18, 2026 AAPL monthly series, effective December 14 through its regular trading cutoff. It checks OCC identity and exact strike, listing and opening status, American exercise, USD, penny-program membership, multiplier, a single 100-share physical equity leg, full allocation, clearing code and T+1 regular settlement. It separates RTH, C1 curb, OCC expiration and price-dependent quoting increments. Other series need independently reviewed terms. See PROGRESS.md for authorities and production evidence. Eligibility here never establishes affordability or trading permission.
- `Poller` allows one outstanding request of up to 20 options. Default intervals are 500 ms for the single monitored position, 1 s for near or liquid contracts and 1.5 s otherwise. Near means within 5% of the stock bid. Liquid requires at least five on each side and a spread within 10% of ask. Every fourth batch rotates one slot to the oldest waiting candidate. Attempt stamps are taken after quota wait as paired UTC/monotonic samples. Candidate observation age and skew are capped at 2 s and 1 s; the original quote-change baseline magnitudes remain diagnostic-only in coverage reports. A failed transport blocks all views. Partial coverage suppresses affected symbols individually.
- The requested 100-contract shortlist is a ceiling. Starts are separated by at least the quota window divided by available slots, rounded up (250 ms in production by default). Admission sizes for all-liquid demand using the slower of pacing and the last 32 successful or partial service times. It reserves one spare dispatch per cycle where possible and a seat per batch for a position. At default pacing that admits at most 57 candidates plus a monitored position. Slower service reduces the shortlist. An infeasible cadence permits only best-effort monitoring and reports degraded. Burst credit never accumulates.
- One `Budgets` instance per app and environment gates subscription, recovery, discovery, snapshots and probe reads. Each endpoint waits one rolling 60-second window on startup, keeps 20% headroom by default and cools down for at least a full window on HTTP 429. Each transient option retry consumes another reservation (one retry by default). A bounded history separates endpoint wait, call duration, post-response processing, queued demand, requested, received and usable symbols. All request scheduling uses monotonic time. Multiple processes sharing an app key must not run concurrently because their counters are local.

```mermaid
flowchart TD
  C[Validated configuration] --> B[Webull adapter]
  B --> M[In-memory market state and feature buffers]
  M --> U[Contract universe and shortlist]
  M --> K[Kronos underlying forecasts]
  U --> H[Chronos-2 IV and premium forecasts]
  K --> J[Joint scenario generator]
  H --> J
  J --> P[OpenGreeks / QuantLib pricing]
  P --> O[Opportunity discovery]
  H --> O
  U --> O
  O --> R[Capital-adaptive risk gate]
  R --> E[Paper execution / order state machine]
  E --> X[Position management and exit policy]
  X --> R
  B --> E
  M --> X
  B --> R
  E --> S[(SQLite operational journal)]
  R --> S
  M --> D[(Parquet historical events)]
  O --> D
  D --> A[DuckDB research / replay]
  V[Independent safety supervisor] --> R
  V --> E
```
Four schedules: hot path normalizes events, updates state and checks risk/orders/positions; pricing/ranking uses current valid forecasts on relevant changes; model workers run batched inference on new complete candles or validated intervals; analytics writer buffers observations asynchronously. Never block risk/order handling on model inference or analytical queries. Prioritize order events; discard/coalesce obsolete quote work only with explicit gap tracking. Every decision references exact as-of snapshot, model version, quote ages and forecast expiration. Use monotonic time for timeouts and UTC for persisted timestamps. Reprice on fresh quotes; invalidate forecasts when materially stale or incompatible. No assumption of HFT: measure actual Webull push/REST limits and network delay.

Phase 1 replay uses a deterministic processing barrier: the replay producer publishes one event and does not advance the shared `ReplayClock` until every active subscriber acknowledges that its handler finished. Consumers must call `Subscription.acknowledge(event_id)` after processing. A stalled subscriber intentionally stalls replay rather than letting handlers observe a future as-of time. Queue-full or no-subscriber failures happen before delivery, leave the clock at the attempted event timestamp, and may be retried with the same event after the cause is cleared. A subscriber that closes after enqueue or a cancelled replay producer invalidates the session; recover from a reconciled checkpoint with a fresh bus and clock. Ordinary publishing is blocked while replay delivery is pending and after failure. The live `publish` path remains non-blocking and reports queue overflow explicitly.

## 3. Proposed configuration (experimental, not optimized)
```yaml
system:
  mode: paper
  timezone: America/New_York
  currency: USD
  starting_capital: 100
  broker: webull
universe:
  tickers: [SPY, QQQ, NVDA, AAPL, TSLA]
  directions: [CALL, PUT]
  min_dte: 0
  max_dte: 30
  allow_short_options: false
  allow_overnight: false
forecasting:
  enabled: false
  horizons_seconds: [60, 180, 300, 600, 900]
  candle_interval_seconds: 60
  context_bars: 256
  kronos_model: Kronos-mini
  chronos_model: chronos-2
  inference_device: auto
  kronos_device: null
  chronos_device: null
pricing:
  enabled: false
  engine_preference: crr_american_remaining_calendar
  date_level_reference: quantlib_american
  european_comparison: opengreeks_bsm
  day_count: Actual365Fixed
  year_fraction_basis: actual365fixed_remaining_calendar_ns
  risk_free_rate: null
risk:
  max_trade_risk_pct: 5
  max_daily_loss_pct: 5
  max_open_positions: 1
  require_settled_cash: true
  allow_leverage: false
execution:
  entry_order_type: LIMIT
  max_holding_seconds: 900
  order_timeout_seconds: 5
  live_trading_enabled: false
```
The 5% full-premium cap allows at most $5 exposure before fees on $100; it may exclude virtually all viable contracts. Do not relax without explicit review. Verify cash settlement, broker restrictions, market calendars, option exercise/expiration and account permissions; do not assume broker API access implies OPRA data or order eligibility. Use broker-reconciled equity, buying power, settlement and position state rather than static starting capital. V1 paper execution only.

## 4. Internal schemas and components
These are internal normalized contracts, not claims about Webull response fields. Version schemas. Prices per share in USD unless noted; monetary/account fields Decimal or integer ticks/cents. Float for models, annualized IV/rates in decimal, Greek units explicitly standardized (theta per day or second, vega per 1 vol point or unit, rho convention). UTC nanoseconds for persisted times; nullable fields must never be filled with fabricated values. Validate bid/ask, timestamp, units, corporate actions, session, contract multipliers and deliverables.

The current event registry supports schema version 1 only and binds each `EventType` to exactly one payload model. Unknown versions and mismatched payloads fail at model validation and serialization; adding a version requires an explicit migration/compatibility policy. Configured forecast horizons must be integer multiples of the configured candle interval so future inference workers cannot silently consume misaligned horizons.

### 01 Configuration
Pydantic typed YAML, validated at startup; disallow incompatible operating modes and unsafe settings. Config revision included in decisions.

### 02 Broker adapter
HTTP queries/trade interface, market-data stream and order event stream as supported by the verified official SDK. Separate read-only/paper path from any future live path. Interfaces: connect, account, positions, open orders, option chain/snapshots, historical bars, subscribe quotes/order events, reconcile; order preview/submit/cancel/replace only through paper/mock in V1. Validate exact method availability and error semantics. Rate-limit, reconnect, backfill gaps and reconcile before resuming. Stable broker instrument IDs and client order IDs.
- EventEnvelope: event_id UUID, event_type enum, schema_version int, source str, source_timestamp_ns int?, received_timestamp_ns int, sequence_number int?, payload typed object.

### 03 Market state
In-memory quote cache, complete candles, rolling features and volatility context; snapshots immutable. Use actual source timestamps and track quote freshness, spreads, underlying/option synchronization. No future leakage.
- UnderlyingQuote: symbol, timestamp_ns, bid, ask, last, bid_size?, ask_size?, cumulative_volume?, data_quality.
- OptionContract: instrument_id, underlying, option_symbol, strike, expiration_timestamp_ns, last_trade_timestamp_ns, right CALL/PUT, exercise_style, settlement_type, multiplier, deliverable, fixed tick_size or dated equity_terms, tradable.
- OptionQuote: instrument_id, timestamp_ns, bid, ask, last?, bid_size?, ask_size?, volume?, open_interest?, implied_volatility?, delta?, gamma?, theta?, vega?, rho?, spread, midpoint, quote_age_ms, data_quality.
- Candle: instrument_id, start_ns, end_ns, open/high/low/close, volume, amount?, is_complete, data_quality.
- FeatureSnapshot: snapshot_id, instrument_id, as_of_ns, feature_version, prices/returns/momentum/realized volatility/IV changes/spread/quote imbalance/Greek changes/moneyness/time remaining, missingness flags.

### 04 Contract universe
Discover chains periodically, shortlist tradable supported contracts across expirations based on liquidity, freshness, realistic affordability and risk; reserve subscription capacity for positions. Avoid survivorship bias in historical discovery. V1 supports standard single-leg long options; reject unsupported deliverables.
- ContractCandidate: instrument_id, underlying, dte, seconds_to_expiration, log_moneyness, estimated_entry_cost, maximum_possible_loss, spread_pct, liquidity_score, eligible, rejection_reasons[].

### 05 Forecasting
Kronos: batched underlying OHLCV/amount forecasting. Chronos-2 and Chronos-3: IV and direct premium forecasts. Chronos-3 runs with `text=None` and `cross_learning=False`; the text extra is forbidden. Past covariates can include underlying/option quotes, IV, Greeks, volume and spreads. Only genuinely known-in-advance covariates may be supplied in the future. Candidate models load sequentially. Defaults remain Kronos-mini / Chronos-2 until a later selection review. Test missing history, session boundaries, stale quotes and model input assumptions. Benchmark CPU/MPS; no model training required to start, but statistical calibration requires real historical data. Model outputs are hypotheses, not validated signals.
- KronosInput: symbol, timestamps[T], ohlcv_amount[T,6], future_timestamps, prediction_length, sample_count. Verify actual library-required fields and sampling output.
- ChronosInput: instrument_id, timestamps, targets dict[array], past_covariates dict[array], known_future_covariates dict[array], prediction_length, quantile_levels[].
- Forecast: forecast_id, model_name/version, instrument_id, target_variable, generated_timestamp_ns, input_cutoff_timestamp_ns, input_bar_end_ns, target_timestamp_ns, horizon_seconds, predicted_mean?, predicted_median?, predicted_point?, point_kind, quantile_levels[], quantile_values[], quantile_kind?, calibration_version?, inference_latency_ms, valid_until_ns, input_digest, sample_count?, seed?, device, model/tokenizer hashes. Kronos point forecasts are sample means; Chronos-2 point forecasts are the library 0.5 quantile. Quantiles stay nullable or explicitly uncalibrated.
- JointScenario: scenario_id, forecast_ids[], as_of_ns, horizon_seconds, future_spot, future_iv, probability_weight, dependence_model_version.
Joint spot/IV scenarios require empirically estimated dependence (paired residuals or validated copula), not independent multiplication of quantile probabilities. If insufficient data, use clearly labeled scenario sensitivity only; no calibrated trade probabilities. Direct Chronos premium forecast is a comparison path, not automatically averaged with structural forecasts. Avoid unsupported interpolations or seconds-level predictions from minute data.

### 06 Pricing
OpenGreeks is the European comparison/structural European engine. Structural American marks use remaining-calendar CRR exact time. QuantLib 1.44 date-level American is labeled reference evidence only; the installed wheel has no intraday Date support, so QuantLib 0DTE fails closed. CRR delta/gamma/theta are lattice-consistent on the escrowed tree. Vega uses convergence-controlled local bump/reprice with the actual two-sided denominator, or a one-sided derivative near the IV boundary; unstable Vega is null. Rho uses a fixed 0.001 rate bump with the actual denominator, one-sided near a zero rate. Discrete dividends use an escrowed approximation and are not claimed as exact ex-date jumps or exact American exercise dynamics. The CRR engine remains a candidate pending independent acceptance and owner approval before merge. Valid pricing publication requires the complete expected horizon/grid, joined structural and direct comparison marks, and mandatory forecast revalidation. After the final revalidation callback, publication resamples the paired clock, rechecks health and freshness against the returned immutable forecast records, and only then stamps and commits. The commit identity check binds scenario horizons/grid, Kronos spot and Chronos IV source IDs and exact source quantiles, Chronos observed-mid comparison target/model/contract/horizon/premium, and the revalidated request’s operational horizon/model/inference policy. Invalid batches stay diagnostic-only and are not consumable publications. Pricing admission is deadline-aware against measured context/workload; the provisional 256-bar occupancy cap is 2 until repeated measurements establish a higher safe cap. The 2 s freshness gate is unchanged. Verify exact APIs, units, early exercise, remaining-calendar time handling and numerical convergence. Use independent analytical references and tree/grid checks. Theoretical mid is not executable; baseline price discrepancy must be handled explicitly. Reject invalid IV, non-American CRR inputs, unsupported settlement/multiplier, unknown dividends, and unsupported rates or yields. A known empty discrete dividend schedule prices the European comparison with yield 0. V1 trade eligibility excludes any contract with a scheduled cash ex-date during remaining contractual life; a known empty schedule is allowed and an unknown schedule is rejected. Nonempty discrete-schedule CRR marks remain diagnostic/reference only pending independent dividend-aware validation and owner approval of that scope restriction.
- PricingInput: instrument_id, exercise_style, option_type, spot_price, strike, implied_volatility, time_to_expiry_years, risk_free_rate, dividend_yield, dividend_schedule, valuation_timestamp_ns.
- PricingResult: instrument_id, theoretical_price, intrinsic_value, extrinsic_value, delta/gamma/theta/vega/rho, vanna?/charm?/vomma?/speed?/color?, pricing_model, computation_latency_ms, valid.
- ScenarioPrice: scenario_id, instrument_id, theoretical_premium, estimated_future_bid?, estimated_future_ask?, assumptions_version.
Use V(t+h)=f(S(t+h),K,IV(t+h),T-h,r,q). Structural American T is remaining-calendar Actual365Fixed. QuantLib date-level evaluation remains a separate reference and is not claimed as intraday-faithful.

### 07 Opportunity discovery
Compare forecast distributions with executable quotes, costs and risk. Hypothetical long-option P&L = multiplier * (future executable bid - entry executable ask) - additional costs; do not double-count spread. Estimate fill uncertainty conservatively. Rank by validated risk-adjusted net expectancy and capital use; use abstention when missing evidence. No arbitrary model weights described as proven; compare no-change, drift, current-IV repricing and direct vs structural forecasts.
- Opportunity: opportunity_id, instrument_id, forecast_ids[], snapshot_id, created_timestamp_ns, horizon_seconds, estimated_entry_price, expected_exit_price, expected_net_pnl, expected_net_return, probability_of_profit?, pnl_quantile_05/50/95?, expected_shortfall?, estimated_fill_probability?, forecast_disagreement, model_calibration_score?, liquidity_score, ranking_score?, valid_until_ns, decision, rejection_reasons[].

### 08 Capital and risk
Deterministic independent veto; atomic capital reservations; whole-contract sizing. For fully paid long options, maximum exposure includes the full premium and costs, not assumed stop execution. Consider available settled cash, buying power, reserved cash, remaining daily loss capacity, aggregate exposure, existing/pending positions and broker restrictions. Reject stale inputs and expired decisions. No force trades; no leverage. Cash-account proceeds are not assumed instantly reusable.
- AccountState: account_id, account_type, equity, settled_cash?, unsettled_cash?, options_buying_power?, reserved_capital, realized_daily_pnl, unrealized_pnl, open_position_count, last_reconciled_ns, trading_enabled.
- RiskDecision: risk_decision_id, opportunity_id, approved, approved_quantity, maximum_entry_price, capital_to_reserve, maximum_possible_loss, daily_risk_remaining, rejection_reasons[], valid_until_ns.
Position size = floor(min(available cash, remaining trade risk budget, remaining daily risk capacity) / all-in max cost per contract). Reject if any mandatory cash/risk data unknown. Use transactional check-and-reserve; never release funds solely because of a timeout.

### 09 Order management (paper/mock first)
Persist order intent and reservation before simulated/external side effects; stable IDs, deduplication and reconciliation. States CREATED, RISK_APPROVED, SUBMITTING, ACKNOWLEDGED, WORKING, PARTIALLY_FILLED, FILLED, CANCEL_PENDING, CANCELED, REJECTED, UNKNOWN. Cancel/fill races and unknown status must be reconciled before releasing residual reservations. Do not assume a timeout means failure or that a limit order fills. Never route to live broker in V1.
- OrderIntent: client_order_id, opportunity_id, instrument_id, side BUY_TO_OPEN/SELL_TO_CLOSE, quantity, order_type, limit_price, time_in_force, created_timestamp_ns, expires_timestamp_ns, risk_decision_id.
- ExecutionReport: client_order_id, broker_order_id, execution_id?, status, requested_quantity, filled_quantity, remaining_quantity, average_fill_price?, fees?, timestamp_ns, rejection_reason?.
- CapitalReservation: reservation_id, client_order_id, amount, status, created_ns, updated_ns.

### 10 Position management
Track actual simulated fills rather than intents. Evaluate continuation value versus immediate liquidation at executable bid, accounting for costs and uncertainty; compare risk breach, time limit and session/expiry cutoffs. No guarantee of exit price or fill. Exit state must be reconciled; closing actions cannot increase exposure. Handle session end, market halts and exercise/assignment risk.
- PositionState: position_id, instrument_id, quantity, average_entry_price, current_bid, current_ask, unrealized_net_pnl, opened_timestamp_ns, holding_time_seconds, original_opportunity_id, latest_forecast_id?, expected_remaining_pnl?, downside_risk?, peak_liquidation_value, exit_deadline_ns, status.
- ExitDecision: position_id, reason EDGE_DECAY/RISK_LIMIT/FORECAST_REVERSAL/TIME_LIMIT/SESSION_CLOSE/EMERGENCY, timestamp_ns, snapshot_id, continuation_value?, decision.
- TradeOutcome: position_id, entry/exit fill IDs, gross/net_pnl, fees, holding_seconds, modeled_vs_realized_slippage, exit_reason, forecast IDs.

### 11 Storage
Owner-approved subsequent-phase direction (December 15, 2026; **not implemented in Phase 2**): hybrid local/cloud analytical storage with a minimal local operational journal.

- **Local SQLite** (minimal operational store; transactional single writer, WAL and tested durability): accounts, orders, executions, positions, capital_reservations, risk_decisions, system_state, event_journal. Unique keys, transactions, migrations, restart/replay tests. Not a bulk market-data warehouse; bounded local temp/cache only as needed.
- **Cloudflare R2** for compressed historical Parquet datasets (private object storage). Parquet via PyArrow for underlying_quotes, option_quotes, candles, option_chains, feature_snapshots, forecasts, pricing_scenarios, opportunities, trade_outcomes; partition by session date and dataset, atomic publishes and schema versions.
- **DuckDB** queries compressed Parquet in R2 directly for walk-forward evaluation, research and diagnostics — outside the execution hot path; no requirement to keep a full historical copy locally.
- **Asynchronous storage** buffers and writers run off the quote/order hot path; never block risk or order handling on analytical I/O. Background seal, catalog, manifest, identity, and Parquet commits for one storage root are serialized by a process-local writer authority. The owner loop only enqueues; it does not wait on that writer fence or catalog fsync. Worker failures record bounded exception type, message, and traceback.
- **Initial cloud budget estimate ~$2/month** for planning only; not a hard cost guarantee. Re-verify pricing before any subscription. No cloud account or Phase 3 implementation is authorized by this architecture note alone.
- Verify broker data storage/usage rights before any persistent collection; retention configurable. No secrets in data.

### 12 Validation and safety
Historical replay uses injected clock and exact as-of events; same strategy interfaces for replay and shadow modes. Conservative fill model based on contemporaneous bid/ask and size; no optimistic mid fills, no future data, no random train/test splits. Evaluate MAE/RMSE, pinball loss, calibration, directional accuracy, net expectancy after costs, drawdown, profit factor, fill rate, latency and uncertainty. Compare simple baselines and ablations. Assess trade selection bias, regime variation, multiple testing and sample size; hold out untouched sessions. A model that predicts price accurately may still have no tradable edge.
Safety supervisor states STARTING, WARMING_UP, READY, TRADING (paper), DEGRADED, HALTED, RECONCILING. Disable entries on stale data, disconnect, unknown orders, model errors, clock skew, queue overflow or risk breach; do not blindly liquidate using stale quotes. Test restart, reconciliation, duplicate events, partial fills, cancel/fill races and emergency stop.

## 5. Repository layout
```text
config/        system.yaml, risk.yaml, universe.yaml
core/          schemas.py, events.py, event_bus.py, scheduler.py, clock.py
broker/        base.py, webull_adapter.py, market_stream.py, order_stream.py, rate_limiter.py, reconciliation.py
market/        state_engine.py, candle_builder.py, option_chain.py, feature_engine.py, volatility_surface.py, contract_filter.py
intelligence/  kronos_engine.py, chronos_engine.py, forecast_tap.py, forecast_worker.py, forecast_registry.py, freeze.py, horizons.py, leakage.py, baselines.py. Scenario generation and calibration remain later-phase work.
pricing/       opengreeks_engine.py, quantlib_engine.py, scenario_pricing.py, pricing_router.py
strategy/      opportunity_engine.py, opportunity_ranker.py, entry_policy.py, exit_policy.py
risk/          risk_engine.py, position_sizer.py, capital_ledger.py, exposure_limits.py
execution/     order_manager.py, order_state_machine.py, position_manager.py, execution_policy.py
storage/       sqlite_store.py, parquet_writer.py, duckdb_analytics.py
research/      historical_replay.py, backtester.py, fill_simulator.py, walk_forward.py, model_evaluation.py
monitoring/    health_monitor.py, safety_supervisor.py, latency_monitor.py, kill_switch.py
tests/         unit/, integration/, replay/, fault_injection/
data/          ignored local data
models/        ignored downloaded weights
main.py, pyproject.toml, .env.example, .gitignore, PROGRESS.md
```
Proposed internal latency targets only: normalization/state update <1 ms each, filtering <5 ms, batch pricing <10 ms, risk <5 ms, ranking <10 ms; inference and external latency must be measured. Report p50/p95/p99 under realistic load; no microsecond/HFT claims.
