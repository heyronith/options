export type HealthField = {
  field_id: string;
  required: boolean;
  source: string;
  kind: string;
  available: boolean;
  value: unknown;
  missing_reason: string | null;
  last_valid_utc_ns: number | null;
  symbol: string | null;
};

export type DashboardSnapshot = {
  snapshot_utc_ns: number | null;
  mode: string;
  paper_routing: string;
  live_routing: boolean;
  supervisor: string;
  readiness: string;
  engine_readiness: string;
  blocking_reasons: string[];
  dashboard_connected: boolean;
  websocket_connected: boolean;
  engine_continues_without_dashboard: boolean;
  identities: Record<string, unknown>;
  session: {
    version: number;
    allocated_capital: string;
    max_risk_per_trade: string;
    max_risk_per_trade_pct: string | null;
    max_daily_loss: string;
    max_daily_loss_pct: string | null;
    daily_net_realized_profit_target: string | null;
    profit_target_blocks_entries: boolean;
    started: boolean;
    graceful_latched: boolean;
    emergency_latched: boolean;
  };
  ledger: {
    cash: string;
    settled_cash: string;
    reserved: string;
    unsettled: Record<string, string>;
    open_premium: string;
    daily_loss: string;
    remaining_trade_budget: string;
    remaining_trade_budget_pct: string | null;
  };
  pnl: {
    realized_closed_subtotal: string;
    unrealized: string | null;
    unresolved_exposure: string[];
    baseline: null;
    edge_claimed: boolean;
  };
  positions: unknown;
  orders: unknown;
  health_matrix: HealthField[];
  latency: { measured: boolean; sample_count: number };
  activity: Array<Record<string, unknown>>;
  phase9: {
    forecast_accuracy: null;
    baseline: null;
    insufficient_sample: boolean;
    synthetic_profit_is_not_edge: boolean;
  };
};

export function displayReadiness(snapshot: DashboardSnapshot, connected: boolean): string {
  if (!connected) {
    return "NOT_READY";
  }
  return snapshot.readiness;
}

export function displayMetric(value: string | null | undefined): string {
  return value == null ? "unavailable" : value;
}

export function displayHealthValue(value: unknown): string {
  if (value == null) {
    return "unavailable";
  }
  if (typeof value === "string" || typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }
  return JSON.stringify(value);
}
