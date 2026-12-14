# Repository instructions for Codex

## Mission
Build a local, non-agentic, event-driven quantitative options research and scalping engine. Read `ARCHITECTURE.md` for the design and `IMPLEMENTATION_PLAN.md` for the gated work sequence. Maintain `PROGRESS.md` as the durable record of implementation, tests, assumptions, blockers and next steps.

## Hard constraints
- Python-first, macOS Apple Silicon (M4, 24 GB RAM); use a reproducible environment and pinned compatible dependencies. No paid inference or cloud infrastructure by default.
- No runtime LLMs, agents, NautilusTrader, CatBoost or LightGBM in V1. Codex is a development tool, not a runtime dependency.
- Webull official OpenAPI/SDK is the intended broker. Verify current documentation, exact endpoints, permissions, market-data entitlements, rate limits and SDK compatibility before implementing; do not invent endpoints or response fields.
- Configurable ticker universe and eligible expirations; short intraday holds independent of DTE. V1 considers single-leg long calls/puts only; no short options, leverage or overnight exposure by design.
- Starting research/paper equity $100; use actual reconciled account values when available. Never weaken risk limits or choose poor contracts merely to force trades. No trades is a valid outcome.
- Default to offline replay, paper or shadow mode; real order submission must remain disabled. Do not submit live orders, enable live mode, or use real credentials during development. Any future live activation is a separate explicit owner decision after independent validation.
- Keep secrets outside tracked files; provide `.env.example` with names only, redact logs, never request or print credentials. Use least-privilege access and separate environments.
- Separate model inference and analytical storage from the quote/order hot path; use bounded queues, immutable timestamped snapshots, explicit backpressure and a single authoritative order/capital state writer.
- No invented fills, historical observations, predictive edge, benchmarks or successful tests. Clearly label simulated data and unresolved assumptions. Never equate a theoretical mark with a realizable bid or ask.

## Engineering workflow
Work by phase; start with read-only discovery and a plan, then implement and test the current phase. Use type hints, small modules, explicit error handling, deterministic replay, UTC timestamps, Decimal or integer ticks/cents for money, and structured logs. Persist critical state before side effects. Test stale data, gaps, disconnects, duplicate events, timeouts, partial fills, cancel/fill races, startup recovery, settlement and risk invariants. Do not silently substitute a model, change architecture, add costs, or bypass validation; document proposed changes and tradeoffs in PROGRESS.md. Keep model and dependency versions, sources, license checks, feature units and test commands recorded. Report what actually passed, what failed and what remains unknown.

## GitHub development and review protocol
- GitHub repository `https://github.com/heyronith/options` is the single source of truth. Keep the local checkout connected to `origin` and synchronize against GitHub before starting work.
- Implement each phase on its own branch named `phase-XX-description` and open a pull request targeting `main`. Do not commit phase implementation directly to `main`.
- Commit all implementation code, tests, configuration, and relevant documentation needed to review or reproduce the phase. Update `PROGRESS.md` with decisions, assumptions, blockers, exact validation commands and observed results before requesting review.
- An independent technical review is mandatory before merging a phase or starting the next phase. The implementation author cannot count their own review as independent. If independent review is not complete, leave the pull request open and stop before the next phase.
- Never merge a pull request, enable auto-merge, or bypass review without explicit user authorization for that action.
- Never conceal incomplete functionality, failed tests, unverified integrations, or unresolved blockers. Do not describe a mock or fake-transport test as a live integration.
- Never commit credentials, account identifiers, private user/account information, or restricted market data. Keep `.env` and sensitive data ignored; scan the complete proposed change and available Git history before every commit/push. Synthetic fixtures must say that they are synthetic. `.gitignore` does not replace the scan.
- Never enable live trading, use real credentials, or submit live orders without explicit user authorization and completed, independently reviewed acceptance criteria. Paper/shadow/offline safeguards remain the default.
- Document architectural changes and their justification, alternatives and tradeoffs in `PROGRESS.md`; obtain explicit owner approval before implementing an architectural change.
