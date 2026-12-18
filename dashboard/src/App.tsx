import { useEffect, useMemo, useRef, useState } from "react";
import {
  acceptSnapshotVersion,
  commandFailed,
  displayHealthValue,
  displayMetric,
  displayNs,
  displayReadiness,
  isSnapshotStale,
  minOptionPoints,
  needsResync,
  type DashboardSnapshot,
  type HealthField,
  type LatencyStage,
} from "./snapshot";

const TOKEN_KEY = "optionsbeta.dashboard.token";

export function App() {
  const [snapshot, setSnapshot] = useState<DashboardSnapshot | null>(null);
  const [connected, setConnected] = useState(false);
  const [csrf, setCsrf] = useState("");
  const [token, setToken] = useState(() => sessionStorage.getItem(TOKEN_KEY) ?? "");
  const [status, setStatus] = useState("connecting");
  const [receivedAtMs, setReceivedAtMs] = useState<number | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [allocated, setAllocated] = useState("100.00");
  const [tradeRisk, setTradeRisk] = useState("50.00");
  const [dailyLoss, setDailyLoss] = useState("50.00");
  const [profitTarget, setProfitTarget] = useState("");
  const latestRef = useRef<DashboardSnapshot | null>(snapshot);
  latestRef.current = snapshot;
  const pendingCommand = useRef<{ id: string; kind: string; extra: Record<string, unknown> } | null>(null);

  function acceptSnapshot(next: DashboardSnapshot) {
    const previous = latestRef.current;
    if (
      !acceptSnapshotVersion(
        previous?.snapshot_version ?? null,
        next.snapshot_version,
        previous?.owner_epoch ?? null,
        next.owner_epoch,
      )
    ) {
      return;
    }
    setSnapshot(next);
    setReceivedAtMs(Date.now());
  }

  async function fetchSnapshot(activeToken: string) {
    if (!activeToken) {
      return;
    }
    const response = await fetch("/api/snapshot", {
      headers: { Authorization: `Bearer ${activeToken}` },
    });
    if (!response.ok) {
      setConnected(false);
      setStatus(`snapshot failed: ${response.status}`);
      return;
    }
    acceptSnapshot((await response.json()) as DashboardSnapshot);
  }

  useEffect(() => {
    const timer = window.setInterval(() => setNowMs(Date.now()), 250);
    return () => window.clearInterval(timer);
  }, []);

  useEffect(() => {
    let cancelled = false;
    async function boot() {
      const session = await fetch("/api/session");
      const body = (await session.json()) as { csrf: string };
      if (!cancelled) {
        setCsrf(body.csrf);
      }
    }
    void boot();
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    if (!token) {
      setConnected(false);
      setStatus("token required for live updates");
      return;
    }
    void fetchSnapshot(token);
    let cancelled = false;
    let socket: WebSocket | null = null;
    let retryMs = 250;
    const connect = () => {
      if (cancelled) {
        return;
      }
      const protocol = window.location.protocol === "https:" ? "wss" : "ws";
      socket = new WebSocket(`${protocol}://${window.location.host}/api/ws`);
      socket.onopen = () => {
        socket?.send(JSON.stringify({ token }));
        setStatus("authenticating");
        retryMs = 250;
      };
      socket.onmessage = (event) => {
        const next = JSON.parse(event.data) as DashboardSnapshot;
        const previous = latestRef.current;
        if (needsResync(previous?.snapshot_version ?? null, next.snapshot_version, next.gap || next.resync)) {
          void fetchSnapshot(token);
        }
        acceptSnapshot(next);
        setConnected(true);
        setStatus("connected");
      };
      socket.onclose = () => {
        setConnected(false);
        setStatus("disconnected");
        if (!cancelled) {
          window.setTimeout(connect, retryMs);
          retryMs = Math.min(retryMs * 2, 2000);
        }
      };
      socket.onerror = () => {
        setConnected(false);
        setStatus("disconnected");
      };
    };
    connect();
    return () => {
      cancelled = true;
      socket?.close();
    };
  }, [token]);

  const stale = isSnapshotStale(receivedAtMs, nowMs);
  const live = connected && !stale;
  const readiness = snapshot ? displayReadiness(snapshot, live) : "NOT_READY";
  const reasons = useMemo(() => {
    if (!snapshot) {
      return ["authoritative snapshot unavailable"];
    }
    if (!connected) {
      return [...snapshot.blocking_reasons, "dashboard disconnected; engine state is not inferred"];
    }
    if (stale) {
      return [...snapshot.blocking_reasons, "dashboard snapshot is stale; engine halt is not inferred"];
    }
    return snapshot.blocking_reasons;
  }, [connected, snapshot, stale]);

  async function send(kind: string, extra: Record<string, unknown> = {}) {
    const command =
      pendingCommand.current && pendingCommand.current.kind === kind
        ? pendingCommand.current
        : { id: `${kind}-${Date.now()}`, kind, extra };
    pendingCommand.current = command;
    try {
      const response = await fetch("/api/commands", {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${token}`,
          "X-CSRF-Token": csrf,
        },
        body: JSON.stringify({
          command_id: command.id,
          kind,
          expected_config_version: snapshot?.session.version,
          ...command.extra,
        }),
      });
      const body = (await response.json()) as { status?: string; detail?: string };
      if (!response.ok || commandFailed(body.status)) {
        setStatus(`${kind}: failed ${body.status ?? response.status} ${body.detail ?? ""}`.trim());
        if (response.status === 409 || body.status === "indeterminate") {
          pendingCommand.current = command;
        } else {
          pendingCommand.current = null;
        }
      } else {
        setStatus(`${kind}: ${body.status} ${body.detail ?? ""}`.trim());
        pendingCommand.current = null;
      }
    } catch {
      setStatus(`${kind}: timeout; retry the same command_id`);
      pendingCommand.current = command;
    }
    await fetchSnapshot(token);
  }

  return (
    <main>
      <section className="bar" aria-label="health status">
        <strong>mode {snapshot?.mode ?? "unknown"}</strong>
        <span>supervisor {snapshot?.supervisor ?? "unknown"}</span>
        <span>readiness {readiness}</span>
        <span>engine {snapshot?.engine_readiness ?? "unknown"}</span>
        <span>
          {snapshot?.source_mode === "real" ? "source" : "fixture"}{" "}
          {snapshot?.source_readiness ?? snapshot?.fixture_readiness ?? "unknown"}
        </span>
        <span>paper {snapshot?.paper_readiness ?? snapshot?.paper_routing ?? "unknown"}</span>
        <span>connection {live ? "connected" : "disconnected"}</span>
        <span>
          webull{" "}
          {snapshot?.source_health == null
            ? "unavailable"
            : snapshot.source_health.connected
              ? `connected ${snapshot.source_health.connect_mode ?? ""}`.trim()
              : "disconnected"}
        </span>
        <span>warmup {snapshot?.warmup?.state ?? "unavailable"}</span>
        <span>cash {snapshot?.ledger.cash ?? "unavailable"}</span>
        <span>reserved {snapshot?.ledger.reserved ?? "unavailable"}</span>
        <span>snapshot {snapshot?.snapshot_utc_ns ?? "unavailable"}</span>
        <span>version {snapshot?.snapshot_version ?? "unavailable"}</span>
        <span>live routing {snapshot?.live_routing ? "enabled" : "disabled"}</span>
      </section>
      <p>{reasons.join(" · ") || "no blocking reasons"}</p>
      <p>{status}</p>
      <label>
        Local operator token
        <input
          value={token}
          onChange={(event) => {
            const next = event.target.value;
            setToken(next);
            sessionStorage.setItem(TOKEN_KEY, next);
          }}
        />
      </label>
      <section className="grid">
        <article className="panel">
          <h2>Capital, risk, and session</h2>
          <p>allocated {snapshot?.session.allocated_capital ?? "unavailable"}</p>
          <p>cash {snapshot?.ledger.cash ?? "unavailable"}</p>
          <p>settled {snapshot?.ledger.settled_cash ?? "unavailable"}</p>
          <p>reserved {snapshot?.ledger.reserved ?? "unavailable"}</p>
          <p>unsettled {JSON.stringify(snapshot?.ledger.unsettled ?? {})}</p>
          <p>
            trade risk {snapshot?.session.max_risk_per_trade ?? "unavailable"} (
            {snapshot?.session.max_risk_per_trade_pct ?? "unavailable"}%)
          </p>
          <p>
            remaining trade budget {snapshot?.ledger.remaining_trade_budget ?? "unavailable"} (
            {snapshot?.ledger.remaining_trade_budget_pct ?? "unavailable"}%)
          </p>
          <p>
            daily loss {snapshot?.ledger.daily_loss ?? "unavailable"} /{" "}
            {snapshot?.session.max_daily_loss ?? "unavailable"} (
            {snapshot?.session.max_daily_loss_pct ?? "unavailable"}%)
          </p>
          <p>
            profit target {displayMetric(snapshot?.session.daily_net_realized_profit_target)} · entries
            stopped {String(snapshot?.session.profit_target_blocks_entries ?? false)}
          </p>
          <p>config version {snapshot?.session.version ?? "unavailable"}</p>
          <p>started {String(snapshot?.session.started ?? false)}</p>
          <label>
            allocated capital
            <input value={allocated} onChange={(event) => setAllocated(event.target.value)} />
          </label>
          <label>
            max risk per trade
            <input value={tradeRisk} onChange={(event) => setTradeRisk(event.target.value)} />
          </label>
          <label>
            max daily loss
            <input value={dailyLoss} onChange={(event) => setDailyLoss(event.target.value)} />
          </label>
          <label>
            optional profit target
            <input
              placeholder="optional profit target"
              value={profitTarget}
              onChange={(event) => setProfitTarget(event.target.value)}
            />
          </label>
          <div>
            <button
              type="button"
              onClick={() =>
                void send("session_config", {
                  config: {
                    allocated_capital: allocated,
                    max_risk_per_trade: tradeRisk,
                    max_daily_loss: dailyLoss,
                    daily_net_realized_profit_target: profitTarget || null,
                  },
                })
              }
            >
              Apply session config
            </button>
            <button type="button" onClick={() => void send("trading_start")}>
              Start
            </button>
            <button type="button" onClick={() => void send("graceful_stop")}>
              Graceful stop
            </button>
            <button type="button" onClick={() => void send("emergency_stop")}>
              Emergency stop
            </button>
          </div>
        </article>
        <article className="panel">
          <h2>Positions, orders, P&amp;L</h2>
          <p>realized closed subtotal {snapshot?.pnl.realized_closed_subtotal ?? "unavailable"}</p>
          <p>unrealized {displayMetric(snapshot?.pnl.unrealized)}</p>
          <p>unresolved {snapshot?.pnl.unresolved_exposure.join(", ") || "none"}</p>
          <p>baseline {displayMetric(snapshot?.pnl.baseline)}</p>
          <p>identities {JSON.stringify(snapshot?.identities ?? {})}</p>
          <pre>{JSON.stringify(snapshot?.positions ?? {}, null, 2)}</pre>
          <pre>{JSON.stringify(snapshot?.orders ?? {}, null, 2)}</pre>
        </article>
        <article className="panel">
          <h2>Source, warmup, and last decision</h2>
          <p>
            source {snapshot?.source_health == null ? "unavailable" : snapshot.source_health.connected ? "connected" : "disconnected"}
            {" · "}mode {snapshot?.source_health?.connect_mode ?? "unavailable"}
            {" · "}session bound {String(snapshot?.source_health?.session_authorization_bound ?? false)}
          </p>
          <p>source fault {snapshot?.source_health?.runtime_error ?? snapshot?.source_health?.pending_source_fault ?? "none"}</p>
          <p>
            warmup {snapshot?.warmup?.state ?? "unavailable"}
            {snapshot?.warmup
              ? ` · underlying ${snapshot.warmup.underlying_bars}/${snapshot.warmup.context_bars_required} (${snapshot.warmup.underlying_source})` +
                ` · min option points ${minOptionPoints(snapshot.warmup)}/${snapshot.warmup.option_points_required}` +
                ` · minutes to close ${snapshot.warmup.minutes_to_close}`
              : ""}
          </p>
          <p>warmup reasons {snapshot?.warmup?.reasons.join(" · ") || "none"}</p>
          <p>
            last decision {snapshot?.last_decision?.kind ?? "unavailable"}
            {snapshot?.last_decision?.instrument_id ? ` ${snapshot.last_decision.instrument_id}` : ""}
          </p>
          <p>decision reasons {snapshot?.last_decision?.reasons.join(" · ") || "none"}</p>
          <p>
            pump deduped {displayHealthValue(snapshot?.resources?.arrivals_deduped)} · coalesced{" "}
            {displayHealthValue(snapshot?.resources?.frames_coalesced)} · book gaps{" "}
            {displayHealthValue(snapshot?.resources?.book_update_gaps)} · inference inflight{" "}
            {displayHealthValue(snapshot?.resources?.inference_inflight)}
          </p>
          <LatencyTable stages={snapshot?.latency.stages ?? {}} />
        </article>
        <article className="panel">
          <h2>Webull and system health</h2>
          <HealthTable fields={snapshot?.health_matrix ?? []} />
        </article>
        <article className="panel">
          <h2>Activity, latency, and Phase 9 evidence</h2>
          <p>forecast accuracy {displayMetric(null)}</p>
          <p>insufficient sample {String(snapshot?.phase9.insufficient_sample ?? true)}</p>
          <p>synthetic profit is not edge</p>
          <p>latency measured {String(snapshot?.latency.measured ?? false)}</p>
          <pre>{JSON.stringify(snapshot?.latency ?? {}, null, 2)}</pre>
          <pre>{JSON.stringify(snapshot?.activity ?? [], null, 2)}</pre>
        </article>
      </section>
    </main>
  );
}

function LatencyTable({ stages }: { stages: Record<string, LatencyStage> }) {
  const entries = Object.entries(stages);
  if (!entries.length) {
    return <p>latency unavailable</p>;
  }
  return (
    <table>
      <thead>
        <tr>
          <th>stage</th>
          <th>count</th>
          <th>p50</th>
          <th>p95</th>
        </tr>
      </thead>
      <tbody>
        {entries.map(([stage, item]) => (
          <tr key={stage}>
            <td>{stage}</td>
            <td>{item.count}</td>
            <td>{displayNs(item.p50_ns)}</td>
            <td>{displayNs(item.p95_ns)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function HealthTable({ fields }: { fields: HealthField[] }) {
  return (
    <table>
      <thead>
        <tr>
          <th>field</th>
          <th>required</th>
          <th>source</th>
          <th>status</th>
          <th>last valid</th>
          <th>value</th>
          <th>reason</th>
        </tr>
      </thead>
      <tbody>
        {fields.map((field) => (
          <tr key={field.field_id}>
            <td>
              {field.field_id}
              {field.symbol ? ` (${field.symbol})` : ""}
            </td>
            <td>{field.required ? "required" : "optional"}</td>
            <td>
              {field.source} / {field.kind}
            </td>
            <td className={field.available ? "ok" : "missing"}>
              {field.available ? "available" : "unavailable"}
            </td>
            <td>{field.last_valid_utc_ns ?? "unavailable"}</td>
            <td>{displayHealthValue(field.value)}</td>
            <td>{field.missing_reason ?? ""}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
