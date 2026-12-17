import { useEffect, useMemo, useState } from "react";
import {
  displayHealthValue,
  displayMetric,
  displayReadiness,
  type DashboardSnapshot,
  type HealthField,
} from "./snapshot";

const TOKEN_KEY = "optionsbeta.dashboard.token";

export function App() {
  const [snapshot, setSnapshot] = useState<DashboardSnapshot | null>(null);
  const [connected, setConnected] = useState(false);
  const [csrf, setCsrf] = useState("");
  const [token, setToken] = useState(() => sessionStorage.getItem(TOKEN_KEY) ?? "");
  const [status, setStatus] = useState("connecting");
  const [allocated, setAllocated] = useState("100.00");
  const [tradeRisk, setTradeRisk] = useState("5.00");
  const [dailyLoss, setDailyLoss] = useState("5.00");
  const [profitTarget, setProfitTarget] = useState("");

  useEffect(() => {
    let cancelled = false;
    async function boot() {
      const session = await fetch("/api/session");
      const body = (await session.json()) as { csrf: string };
      if (!cancelled) {
        setCsrf(body.csrf);
      }
      const response = await fetch("/api/snapshot");
      const next = (await response.json()) as DashboardSnapshot;
      if (!cancelled) {
        setSnapshot(next);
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
    const protocol = window.location.protocol === "https:" ? "wss" : "ws";
    const socket = new WebSocket(
      `${protocol}://${window.location.host}/api/ws?token=${encodeURIComponent(token)}`,
    );
    socket.onopen = () => {
      setConnected(true);
      setStatus("connected");
    };
    socket.onmessage = (event) => {
      setSnapshot(JSON.parse(event.data) as DashboardSnapshot);
    };
    socket.onclose = () => {
      setConnected(false);
      setStatus("disconnected");
    };
    socket.onerror = () => {
      setConnected(false);
      setStatus("disconnected");
    };
    return () => socket.close();
  }, [token]);

  const readiness = snapshot ? displayReadiness(snapshot, connected) : "NOT_READY";
  const reasons = useMemo(() => {
    if (!snapshot) {
      return ["authoritative snapshot unavailable"];
    }
    if (!connected) {
      return [...snapshot.blocking_reasons, "dashboard disconnected; engine state is not inferred"];
    }
    return snapshot.blocking_reasons;
  }, [connected, snapshot]);

  async function send(kind: string, extra: Record<string, unknown> = {}) {
    const response = await fetch("/api/commands", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${token}`,
        "X-CSRF-Token": csrf,
      },
      body: JSON.stringify({
        command_id: `${kind}-${Date.now()}`,
        kind,
        expected_config_version: snapshot?.session.version,
        ...extra,
      }),
    });
    const body = (await response.json()) as { status?: string; detail?: string };
    setStatus(`${kind}: ${body.status ?? response.status} ${body.detail ?? ""}`.trim());
    const next = await fetch("/api/snapshot");
    setSnapshot((await next.json()) as DashboardSnapshot);
  }

  return (
    <main>
      <section className="bar" aria-label="health status">
        <strong>mode {snapshot?.mode ?? "unknown"}</strong>
        <span>supervisor {snapshot?.supervisor ?? "unknown"}</span>
        <span>readiness {readiness}</span>
        <span>engine {snapshot?.engine_readiness ?? "unknown"}</span>
        <span>connection {connected ? "connected" : "disconnected"}</span>
        <span>snapshot {snapshot?.snapshot_utc_ns ?? "unavailable"}</span>
        <span>paper {snapshot?.paper_routing ?? "unknown"}</span>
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
          <input value={allocated} onChange={(event) => setAllocated(event.target.value)} />
          <input value={tradeRisk} onChange={(event) => setTradeRisk(event.target.value)} />
          <input value={dailyLoss} onChange={(event) => setDailyLoss(event.target.value)} />
          <input
            placeholder="optional profit target"
            value={profitTarget}
            onChange={(event) => setProfitTarget(event.target.value)}
          />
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
