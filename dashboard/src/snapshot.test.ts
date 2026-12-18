import { describe, expect, it } from "vitest";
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
} from "./snapshot";

const snapshot = {
  snapshot_utc_ns: 1,
  snapshot_version: 4,
  mode: "offline_replay",
  paper_routing: "disabled",
  live_routing: false,
  supervisor: "READY",
  readiness: "READY",
  engine_readiness: "READY",
  blocking_reasons: [],
  dashboard_connected: true,
  websocket_connected: true,
  engine_continues_without_dashboard: true,
  identities: { policy_id: "research_paper_v1" },
  session: {
    version: 1,
    allocated_capital: "100.00",
    max_risk_per_trade: "50.00",
    max_risk_per_trade_pct: "50",
    max_daily_loss: "50.00",
    max_daily_loss_pct: "50",
    daily_net_realized_profit_target: null,
    profit_target_blocks_entries: false,
    started: true,
    graceful_latched: false,
    emergency_latched: false,
  },
  ledger: {
    cash: "100.00",
    settled_cash: "100.00",
    reserved: "0",
    unsettled: {},
    open_premium: "0",
    daily_loss: "0",
    remaining_trade_budget: "50.00",
    remaining_trade_budget_pct: "50",
  },
  pnl: {
    realized_closed_subtotal: "0.98",
    unrealized: null,
    unresolved_exposure: [],
    baseline: null,
    edge_claimed: false,
  },
  positions: {},
  orders: {},
  health_matrix: [],
  latency: { measured: false, sample_count: 0 },
  activity: [],
  phase9: {
    forecast_accuracy: null,
    baseline: null,
    insufficient_sample: true,
    synthetic_profit_is_not_edge: true,
  },
} satisfies DashboardSnapshot;

describe("backend snapshot rendering", () => {
  it("does not invent readiness or zero unavailable metrics", () => {
    expect(displayReadiness(snapshot, false)).toBe("NOT_READY");
    expect(displayReadiness(snapshot, true)).toBe("READY");
    expect(displayMetric(snapshot.pnl.unrealized)).toBe("unavailable");
    expect(displayMetric(snapshot.pnl.realized_closed_subtotal)).toBe("0.98");
    expect(snapshot.pnl.baseline).toBeNull();
    expect(displayHealthValue(null)).toBe("unavailable");
  });

  it("treats missing or aged snapshots as stale and requires resync on gaps", () => {
    expect(isSnapshotStale(null, 5_000)).toBe(true);
    expect(isSnapshotStale(1_000, 2_500)).toBe(false);
    expect(isSnapshotStale(1_000, 3_100)).toBe(true);
    expect(needsResync(4, 6, false)).toBe(true);
    expect(needsResync(4, 5, true)).toBe(true);
    expect(needsResync(4, 5, false)).toBe(false);
    expect(acceptSnapshotVersion(5, 4, 1, 1)).toBe(false);
    expect(acceptSnapshotVersion(5, 5, 1, 1)).toBe(true);
    expect(acceptSnapshotVersion(5, 1, 1, 2)).toBe(true);
    expect(commandFailed("rejected")).toBe(true);
    expect(commandFailed("indeterminate")).toBe(true);
    expect(commandFailed("applied")).toBe(false);
  });
});

describe("source surfaces", () => {
  it("shows unavailable instead of inventing latency or warmup values", () => {
    expect(displayNs(null)).toBe("unavailable");
    expect(displayNs(1_500_000)).toBe("1.50 ms");
    expect(minOptionPoints(null)).toBeNull();
    expect(
      minOptionPoints({
        state: "WARMING_UP",
        underlying_bars: 256,
        underlying_source: "historical_bootstrap",
        context_bars_required: 256,
        option_points: { C1: 4, C2: 9 },
        option_points_required: 32,
        minutes_to_close: 300,
        earliest_ready_utc_ns: null,
        reasons: [],
      }),
    ).toBe(4);
  });
});
