// Sample data for `index.html?demo=1` (no backend needed). Shapes follow alert.v1 and
// symbol_features_1m.v1, so the UI code path is the same as with the real API. The UI shows a
// "DỮ LIỆU MẪU" badge whenever this module is active. Nothing here is market data.

import { MINUTE_US, deriveCases, severityFromScore } from "./lib.js";

const SYMBOLS = [
  { symbol: "ABC-USDT", base: 0.031, exchange: "binance" },
  { symbol: "PEPX-USDT", base: 0.0008, exchange: "okx" },
  { symbol: "NOVA-USDT", base: 1.42, exchange: "binance" },
  { symbol: "BTC-USDT", base: 96500, exchange: "binance" },
  { symbol: "ETH-USDT", base: 3380, exchange: "okx" },
];

const REASON_TEMPLATES = {
  VOLUME_Z_HIGH: { min: 5.5, max: 22, threshold: 5.0, unit: "z" },
  PRICE_SPIKE: { min: 15.5, max: 80, threshold: 15.0, unit: "%" },
  TAKER_BUY_DOMINANT: { min: 0.76, max: 0.97, threshold: 0.75, unit: "" },
};

export const DEMO_WALLETS = {
  "0x7f3a000000000000000000000000000000000001": {
    schema_version: "1.0",
    address: "0x7f3a000000000000000000000000000000000001",
    chain: "eth",
    risk_score: 0.62,
    taint_score: 0.5,
    hops_to_nearest_bad: 1,
    nearest_bad_address: "0x1111111111111111111111111111111111111111",
    nearest_bad_source: "darklist",
    label_sources: [],
    is_exchange_wallet: false,
    pagerank: 0.00012,
    fan_in: 3,
    fan_out: 41,
    total_in_usd: 180000.0,
    total_out_usd: 179500.0,
    first_seen_ts_us: 1794700000000000,
    last_seen_ts_us: 1794812063000000,
    as_of_date: "2026-11-15",
    computed_at_ts_us: 1794830000000000,
  },
  "0x1111111111111111111111111111111111111111": {
    schema_version: "1.0",
    address: "0x1111111111111111111111111111111111111111",
    chain: "eth",
    risk_score: 1.0,
    taint_score: 1.0,
    hops_to_nearest_bad: 0,
    nearest_bad_address: "0x1111111111111111111111111111111111111111",
    nearest_bad_source: "ofac",
    label_sources: ["ofac"],
    is_exchange_wallet: false,
    pagerank: 0.00051,
    fan_in: 812,
    fan_out: 14,
    total_in_usd: 9400000.0,
    total_out_usd: 1200000.0,
    first_seen_ts_us: 1790000000000000,
    last_seen_ts_us: 1794811000000000,
    as_of_date: "2026-11-15",
    computed_at_ts_us: 1794830000000000,
  },
};

/** Small seeded PRNG (mulberry32), so a demo run is repeatable. */
export function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function hashString(s) {
  let h = 2166136261;
  for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619);
  return h >>> 0;
}

function uuid(rng) {
  const hex = (n) => Array.from({ length: n }, () => Math.floor(rng() * 16).toString(16)).join("");
  return `${hex(8)}-${hex(4)}-4${hex(3)}-${"89ab"[Math.floor(rng() * 4)]}${hex(3)}-${hex(12)}`;
}

function alignToMinute(tsUs) {
  return Math.floor(tsUs / MINUTE_US) * MINUTE_US;
}

/** One alert matching alert.v1 (window = 1 min, risk and severity consistent, reasons present). */
export function makeAlert(rng, nowUs, caseOf) {
  const pick = SYMBOLS[Math.floor(rng() * SYMBOLS.length)];
  const roll = rng();
  const alert_type = roll < 0.72 ? "PUMP_SUSPECTED" : roll < 0.86 ? "DUMP_PHASE" : "WASH_TRADING_SUSPECTED";
  const risk = Math.round((0.45 + rng() * 0.52) * 100) / 100;
  const windowStart = alignToMinute(nowUs) - MINUTE_US * Math.floor(rng() * 3);
  const windowEnd = windowStart + MINUTE_US;
  const caseId = caseOf(pick.symbol, pick.exchange, windowStart);
  const reasons = Object.entries(REASON_TEMPLATES)
    .filter(() => rng() < 0.75)
    .map(([code, t]) => ({
      code,
      value: Math.round((t.min + rng() * (t.max - t.min)) * 100) / 100,
      threshold: t.threshold,
      description: null,
    }));
  if (reasons.length === 0) reasons.push({ code: "VOLUME_Z_HIGH", value: 6.1, threshold: 5.0, description: null });
  return {
    schema_version: "1.0",
    alert_id: uuid(rng),
    case_id: caseId,
    alert_type,
    symbol: pick.symbol,
    exchange: pick.exchange,
    window_start_ts_us: windowStart,
    window_end_ts_us: windowEnd,
    detected_at_ts_us: windowEnd + Math.floor(1_000_000 + rng() * 3_500_000),
    risk_score: risk,
    severity: severityFromScore(risk),
    reasons,
    evidence: {
      trade_count: Math.floor(500 + rng() * 6000),
      // derived from the reasons (no extra rng calls, so seeded runs stay identical)
      volume_z: reasons.find((r) => r.code === "VOLUME_Z_HIGH")?.value ?? Math.round((3 + risk * 10) * 10) / 10,
      price_change_pct: (alert_type === "DUMP_PHASE" ? -1 : 1) * (reasons.find((r) => r.code === "PRICE_SPIKE")?.value ?? Math.round(risk * 200) / 10),
    },
    rule_version: alert_type === "PUMP_SUSPECTED" ? "pump-v1" : "dump-v1",
    model_version: null,
    replay_run_id: null,
  };
}

/** Per-minute feature rows around a window. Spikes sit on the alert windows. */
export function makeFeatures(symbol, exchange, fromUs, toUs, spikes) {
  const meta = SYMBOLS.find((s) => s.symbol === symbol) ?? SYMBOLS[0];
  const rng = mulberry32(hashString(`${symbol}|${fromUs}`));
  const rows = [];
  let price = meta.base * (1 + (rng() - 0.5) * 0.01);
  for (let t = alignToMinute(fromUs); t <= toUs; t += MINUTE_US) {
    const open = price;
    const spike = spikes.some((s) => t >= s && t < s + MINUTE_US);
    const drift = (rng() - 0.5) * 0.004;
    const close = open * (1 + drift + (spike ? 0.02 + rng() * 0.06 : 0));
    const high = Math.max(open, close) * (1 + rng() * 0.002);
    const low = Math.min(open, close) * (1 - rng() * 0.002);
    const volumeUsd = (15000 + rng() * 9000) * (spike ? 25 + rng() * 15 : 1);
    price = close;
    rows.push({
      schema_version: "1.0",
      symbol,
      exchange,
      window_seconds: 60,
      window_start_ts_us: t,
      window_end_ts_us: t + MINUTE_US,
      trade_count: Math.round(volumeUsd / 150),
      volume_base: Math.round(volumeUsd / close),
      volume_usd: Math.round(volumeUsd * 100) / 100,
      open: Number(open.toPrecision(6)),
      high: Number(high.toPrecision(6)),
      low: Number(low.toPrecision(6)),
      close: Number(close.toPrecision(6)),
      vwap: Number(((open + close) / 2).toPrecision(6)),
      price_change_pct: Math.round(((close - open) / open) * 10000) / 100,
      taker_buy_ratio: Math.round((spike ? 0.8 + rng() * 0.18 : 0.42 + rng() * 0.16) * 1000) / 1000,
      volume_z: spike ? 12 + rng() * 10 : Math.round((rng() * 2 - 1) * 100) / 100,
      baseline_volume_usd: 16000,
      is_complete: true,
      computed_at_ts_us: t + MINUTE_US + 200_000,
      replay_run_id: null,
    });
  }
  return rows;
}

class DemoError extends Error {
  constructor(status, detail) {
    super(detail);
    this.status = status;
  }
}

/**
 * Demo backend. `route(path)` mirrors the API routes the dashboard calls. `tick(nowUs)` produces
 * one live alert. Both use the same state, so cases and features stay consistent with the feed.
 */
export function createDemo(seed = 20261208, initialCount = 18, nowUs = Date.now() * 1000, historyCount = 0) {
  const rng = mulberry32(seed);
  const alerts = [];
  const lastCaseBySymbol = new Map();

  const caseOf = (symbol, exchange, windowStart) => {
    const key = `${symbol}|${exchange}`;
    const prev = lastCaseBySymbol.get(key);
    if (prev && windowStart - prev.last <= 30 * MINUTE_US) {
      prev.last = Math.max(prev.last, windowStart);
      return prev.id;
    }
    const id = `${symbol}:${exchange}:${windowStart}`;
    lastCaseBySymbol.set(key, { id, last: windowStart });
    return id;
  };

  // Optional week of history for the overview page. Own rng and ends 2 h before `now`, so the
  // recent alerts below are identical to a run without history.
  if (historyCount > 0) {
    const hrng = mulberry32(seed + 1);
    const times = [];
    while (times.length < historyCount) {
      const t = nowUs - 2 * 60 * MINUTE_US - Math.floor(hrng() * 7 * 24 * 60) * MINUTE_US;
      const hourVn = (new Date((t + 7 * 60 * MINUTE_US) / 1000).getUTCHours());
      if (hrng() < 0.3 + 0.7 * Math.exp(-((hourVn - 21) ** 2) / 18)) times.push(t); // evening peak
    }
    times.sort((a, b) => a - b);
    for (const t of times) alerts.push(makeAlert(hrng, t, caseOf));
  }

  for (let i = 0; i < initialCount; i++) {
    const at = nowUs - Math.floor(rng() * 55 * MINUTE_US);
    alerts.push(makeAlert(rng, at, caseOf));
  }
  alerts.sort((a, b) => b.detected_at_ts_us - a.detected_at_ts_us);

  const spikesFor = (symbol, exchange, fromUs, toUs) =>
    alerts
      .filter((a) => a.symbol === symbol && a.exchange === exchange)
      .map((a) => a.window_start_ts_us)
      .filter((s) => s >= fromUs && s <= toUs);

  function route(path, now = Date.now() * 1000) {
    const url = new URL(path, "http://demo.local");
    const parts = url.pathname.split("/").filter(Boolean);
    const q = url.searchParams;

    if (parts[0] === "alerts" && parts.length === 1) {
      return { items: alerts.slice(0, Number(q.get("limit") ?? 50)), next_cursor: null };
    }
    if (parts[0] === "alerts" && parts.length === 2) {
      const hit = alerts.find((a) => a.alert_id === parts[1]);
      if (!hit) throw new DemoError(404, "alert not found");
      return hit;
    }
    if (parts[0] === "cases" && parts.length === 1) {
      const cases = deriveCases(alerts).map((c) => ({
        ...c,
        status: now - c.last_alert_ts_us < 30 * MINUTE_US ? "open" : "closed",
      }));
      return { items: cases, next_cursor: null };
    }
    if (parts[0] === "cases" && parts.length === 2) {
      const caseId = decodeURIComponent(parts[1]);
      const caseDoc = deriveCases(alerts).find((c) => c.case_id === caseId);
      if (!caseDoc) throw new DemoError(404, "case not found");
      const lo = caseDoc.first_alert_ts_us - 30 * MINUTE_US;
      const hi = caseDoc.last_alert_ts_us + 30 * MINUTE_US;
      const caseAlerts = alerts.filter((a) => a.case_id === caseId).reverse();
      return {
        case: { ...caseDoc, status: now - caseDoc.last_alert_ts_us < 30 * MINUTE_US ? "open" : "closed" },
        alerts: caseAlerts,
        features: makeFeatures(
          caseDoc.symbol,
          caseDoc.exchange,
          lo,
          hi,
          spikesFor(caseDoc.symbol, caseDoc.exchange, lo, hi),
        ),
        context: { from_ts_us: lo, to_ts_us: hi },
      };
    }
    if (parts[0] === "symbols" && parts[2] === "features") {
      const symbol = parts[1];
      const exchange = q.get("exchange") ?? "ALL";
      const lo = Number(q.get("from_ts_us") ?? now - 60 * MINUTE_US);
      const hi = Number(q.get("to_ts_us") ?? now);
      return { items: makeFeatures(symbol, exchange, lo, hi, spikesFor(symbol, exchange, lo, hi)) };
    }
    if (parts[0] === "wallets" && parts[2] === "risk") {
      const addr = parts[1].toLowerCase();
      if (!/^0x[0-9a-f]{40}$/.test(addr)) throw new DemoError(422, "address must be 0x followed by 40 hex characters");
      const doc = DEMO_WALLETS[addr];
      if (!doc) throw new DemoError(404, "address not in wallet risk data");
      return doc;
    }
    throw new DemoError(404, `no demo route for ${url.pathname}`);
  }

  /** Create one new alert at `nowUs` and store it. The feed receives it like a WebSocket push. */
  function tick(now) {
    const alert = makeAlert(rng, now, caseOf);
    alerts.unshift(alert);
    return alert;
  }

  return { route, tick, alerts, DemoError };
}

export { DemoError };
