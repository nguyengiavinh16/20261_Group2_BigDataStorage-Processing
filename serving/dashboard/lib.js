// Pure helpers for the CryptoGuard dashboard (MLS-05). No DOM access, so `node --test` covers them.
// Field names follow contracts/schemas/alert.v1 and symbol_features_1m.v1; timestamps are *_ts_us.

export const MINUTE_US = 60_000_000;
export const SEVERITY_ORDER = ["low", "medium", "high", "critical"];

function pumpKey(alert) {
  return alert.alert_type === "PUMP_SUSPECTED" && alert.case_id
    ? JSON.stringify([alert.replay_run_id ?? null, alert.case_id])
    : null;
}

// Input is filtered and newest first. Preserve order by last activity and
// show the highest-risk matching window, preferring the newest on a tie.
export function groupFeedAlerts(alerts) {
  const rows = [];
  const pumps = new Map();
  for (const alert of alerts) {
    const key = pumpKey(alert);
    const row = pumps.get(key);
    if (row) {
      row.count++;
      if (alert.risk_score > row.alert.risk_score) row.alert = alert;
    } else {
      const item = { alert, count: 1 };
      rows.push(item);
      if (key) pumps.set(key, item);
    }
  }
  return rows;
}

// Scope suppression to the open dashboard. Preserve every alert in the feed.
export function createToastFilter(limit) {
  const pumps = new Set();
  return (alert) => {
    if (alert.severity !== "critical") return false;
    const key = pumpKey(alert);
    if (!key) return true;
    if (pumps.has(key)) return false;
    pumps.add(key);
    if (pumps.size > limit) pumps.delete(pumps.values().next().value);
    return true;
  };
}

export const SEVERITY_LABEL = {
  low: "Thấp",
  medium: "Trung bình",
  high: "Cao",
  critical: "Nghiêm trọng",
};

export const ALERT_TYPE_LABEL = {
  PUMP_SUSPECTED: "Nghi bơm giá",
  DUMP_PHASE: "Pha xả hàng",
  WASH_TRADING_SUSPECTED: "Nghi wash trading",
  CROSS_VENUE_DIVERGENCE: "Lệch giá giữa sàn",
  SPOOFING_SUSPECTED: "Nghi spoofing",
  RISKY_INFLOW_TO_EXCHANGE: "Dòng tiền rủi ro vào sàn",
};

export const REASON_LABEL = {
  VOLUME_Z_HIGH: "Khối lượng vượt nền",
  PRICE_SPIKE: "Giá tăng đột biến",
  TAKER_BUY_DOMINANT: "Lệnh mua chủ động áp đảo",
  INCOMPLETE_WINDOW: "Dữ liệu cửa sổ chưa đủ",
  PRICE_DROP_AFTER_PUMP: "Giá giảm sau khi bơm",
  CROSS_VENUE_DIVERGENCE: "Lệch giá giữa các sàn",
  NO_NEWS: "Không có tin tức",
  RISKY_INFLOW_TO_EXCHANGE: "Dòng tiền rủi ro vào sàn",
  MODEL_SCORE_HIGH: "Điểm mô hình cao",
};

export const SOURCE_LABEL = {
  ofac: "OFAC SDN",
  darklist: "Darklist",
  opensanctions: "OpenSanctions",
  manual: "Gán thủ công",
};

const HTML_ESCAPES = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };

/** Escape any value before it goes into innerHTML. Alert text comes from upstream data. */
export function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => HTML_ESCAPES[ch]);
}

/** Same thresholds as alert.v1: low <0.5, medium <0.7, high <0.9, critical >=0.9. */
export function severityFromScore(score) {
  if (score >= 0.9) return "critical";
  if (score >= 0.7) return "high";
  if (score >= 0.5) return "medium";
  return "low";
}

export function reasonLabel(code) {
  const key = String(code);
  return REASON_LABEL[key] ?? key.replaceAll("_", " ").toLowerCase();
}

export function alertTypeLabel(type) {
  return ALERT_TYPE_LABEL[type] ?? String(type);
}

export function sourceLabel(source) {
  return SOURCE_LABEL[source] ?? String(source ?? "");
}

// ---------- formatting ----------

const pad2 = (n) => String(n).padStart(2, "0");

/** Local wall-clock HH:MM:SS from epoch microseconds. */
export function fmtClock(tsUs) {
  const d = new Date(Math.floor(tsUs / 1000));
  return `${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
}

/** Local date and time, dd/mm HH:MM. */
export function fmtDateTime(tsUs) {
  const d = new Date(Math.floor(tsUs / 1000));
  return `${pad2(d.getDate())}/${pad2(d.getMonth() + 1)} ${fmtClock(tsUs).slice(0, 5)}`;
}

export function fmtAgo(tsUs, nowUs) {
  const secs = Math.max(0, Math.round((nowUs - tsUs) / 1_000_000));
  if (secs < 10) return "vừa xong";
  if (secs < 60) return `${secs} giây trước`;
  const mins = Math.floor(secs / 60);
  if (mins < 60) return `${mins} phút trước`;
  const hours = Math.floor(mins / 60);
  if (hours < 24) return `${hours} giờ trước`;
  return `${Math.floor(hours / 24)} ngày trước`;
}

export function fmtUsd(value) {
  if (value === null || value === undefined || Number.isNaN(value)) return "—";
  const abs = Math.abs(value);
  if (abs >= 1e9) return `$${(value / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `$${(value / 1e6).toFixed(2)}M`;
  if (abs >= 1e3) return `$${(value / 1e3).toFixed(1)}K`;
  return `$${value.toFixed(0)}`;
}

export function fmtPct(value, digits = 2) {
  if (value === null || value === undefined || Number.isNaN(value)) return "—";
  const sign = value > 0 ? "+" : "";
  return `${sign}${value.toFixed(digits)}%`;
}

export function fmtScore(value) {
  return value === null || value === undefined ? "—" : Number(value).toFixed(2);
}

export function shortAddress(addr) {
  return addr && addr.length > 12 ? `${addr.slice(0, 6)}…${addr.slice(-4)}` : addr ?? "";
}

// ---------- motion and geometry ----------

export function easeOutCubic(t) {
  const x = Math.min(1, Math.max(0, t));
  return 1 - (1 - x) ** 3;
}

/** Stroke geometry for a circular score gauge: a full ring drawn from 0 to score. */
export function ringGeometry(score, radius = 44) {
  const circumference = 2 * Math.PI * radius;
  const clamped = Math.min(1, Math.max(0, Number(score) || 0));
  return { circumference, offset: circumference * (1 - clamped) };
}

/** X position of an event on a timeline that ends at nowUs. Null when outside the window. */
export function timelineX(tsUs, nowUs, windowUs, width) {
  const frac = (tsUs - (nowUs - windowUs)) / windowUs;
  if (frac < 0 || frac > 1) return null;
  return frac * width;
}

// ---------- feed state ----------

const byDetectedDesc = (a, b) =>
  b.detected_at_ts_us - a.detected_at_ts_us || String(b.alert_id).localeCompare(String(a.alert_id));

/** Insert or refresh one alert in a newest-first list, keeping at most `max` rows. */
export function mergeAlert(list, alert, max = 300) {
  const rest = list.filter((a) => a.alert_id !== alert.alert_id);
  return [alert, ...rest].sort(byDetectedDesc).slice(0, max);
}

export function mergeAlerts(list, incoming, max = 300) {
  return incoming.reduce((acc, a) => mergeAlert(acc, a, max), list);
}

/**
 * Feed filters. `minSeverity` is a floor ("from high up"), `symbol` is a case-insensitive
 * substring, `type` is an exact alert_type or empty.
 */
export function matchesFilter(alert, f = {}) {
  if (f.type && alert.alert_type !== f.type) return false;
  if (f.minSeverity) {
    const floor = SEVERITY_ORDER.indexOf(f.minSeverity);
    if (SEVERITY_ORDER.indexOf(alert.severity) < floor) return false;
  }
  if (f.symbol && !alert.symbol.toUpperCase().includes(f.symbol.trim().toUpperCase())) {
    return false;
  }
  return true;
}

/** Headline numbers for the feed: alerts in the last hour, critical count, symbols, open cases. */
export function feedSummary(alerts, nowUs) {
  const hourAgo = nowUs - 60 * MINUTE_US;
  const recent = alerts.filter((a) => a.detected_at_ts_us >= hourAgo);
  return {
    alertsLastHour: recent.length,
    criticalLastHour: recent.filter((a) => a.severity === "critical").length,
    symbolsLastHour: new Set(recent.map((a) => a.symbol)).size,
    casesTouched: new Set(alerts.map((a) => a.case_id)).size,
  };
}

/** Group alerts by reason code for the case page: count, max value, threshold, description. */
export function groupReasons(alerts) {
  const byCode = new Map();
  for (const alert of alerts) {
    for (const r of alert.reasons ?? []) {
      const cur = byCode.get(r.code) ?? {
        code: r.code,
        count: 0,
        value: null,
        threshold: r.threshold ?? null,
        description: r.description ?? null,
      };
      cur.count += 1;
      if (typeof r.value === "number" && (cur.value === null || r.value > cur.value)) {
        cur.value = r.value;
      }
      byCode.set(r.code, cur);
    }
  }
  return [...byCode.values()].sort((a, b) => b.count - a.count || a.code.localeCompare(b.code));
}

/**
 * Group alerts into case summaries by their contract `case_id` (demo mode only; the API returns
 * real cases from the sink). Shape follows the Mongo `cases` documents, with _id = case_id.
 */
export function deriveCases(alerts) {
  const byId = new Map();
  for (const a of alerts) {
    let c = byId.get(a.case_id);
    if (!c) {
      c = {
        _id: a.case_id,
        case_id: a.case_id,
        symbol: a.symbol,
        exchange: a.exchange,
        status: "open",
        first_alert_ts_us: a.window_start_ts_us,
        last_alert_ts_us: a.window_start_ts_us,
        max_risk: 0,
        alert_types: [],
        alert_count: 0,
      };
      byId.set(a.case_id, c);
    }
    c.first_alert_ts_us = Math.min(c.first_alert_ts_us, a.window_start_ts_us);
    c.last_alert_ts_us = Math.max(c.last_alert_ts_us, a.window_start_ts_us);
    c.max_risk = Math.max(c.max_risk, a.risk_score);
    c.alert_count += 1;
    if (!c.alert_types.includes(a.alert_type)) c.alert_types.push(a.alert_type);
  }
  return [...byId.values()].sort((a, b) => b.last_alert_ts_us - a.last_alert_ts_us);
}

// ---------- chart geometry (case page) ----------

export function linearScale(d0, d1, r0, r1) {
  const span = d1 - d0 || 1;
  return (v) => r0 + ((v - d0) / span) * (r1 - r0);
}

/**
 * Price line, filled area, and volume bars for a case window, in SVG user units.
 * `features` are symbol_features_1m rows; `x0..x1` is the time domain (microseconds).
 */
export function buildChart(features, { width, height, x0, x1, pad = { l: 56, r: 16, t: 16, b: 28 } }) {
  const plotW = width - pad.l - pad.r;
  const plotH = height - pad.t - pad.b;
  const volH = plotH * 0.22;
  const priceBottom = pad.t + plotH - volH - 8;
  const priceTop = pad.t;
  const x = linearScale(x0, x1, pad.l, pad.l + plotW);
  const lows = features.map((f) => f.low);
  const highs = features.map((f) => f.high);
  const lo = features.length ? Math.min(...lows) : 0;
  const hi = features.length ? Math.max(...highs) : 1;
  const margin = (hi - lo) * 0.08 || Math.abs(hi) * 0.01 || 1;
  const y = linearScale(lo - margin, hi + margin, priceBottom, priceTop);
  const maxVol = Math.max(1, ...features.map((f) => f.volume_usd ?? 0));
  const barW = Math.max(1.5, (plotW / Math.max(1, features.length)) * 0.7);

  const pts = features.map((f) => ({
    x: x(f.window_start_ts_us + MINUTE_US / 2),
    y: y(f.close),
    t: f.window_start_ts_us,
    close: f.close,
  }));
  const line = pts.map((p, i) => `${i ? "L" : "M"}${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(" ");
  const area = pts.length
    ? `${line} L${pts[pts.length - 1].x.toFixed(1)},${priceBottom} L${pts[0].x.toFixed(1)},${priceBottom} Z`
    : "";
  const bars = features.map((f) => {
    const h = ((f.volume_usd ?? 0) / maxVol) * volH;
    return {
      x: x(f.window_start_ts_us + MINUTE_US / 2) - barW / 2,
      y: pad.t + plotH - h,
      w: barW,
      h,
      buy: (f.taker_buy_ratio ?? 0.5) >= 0.6,
    };
  });
  return {
    line,
    area,
    bars,
    points: pts,
    x,
    y,
    plot: { left: pad.l, right: pad.l + plotW, top: pad.t, bottom: pad.t + plotH, priceBottom },
    yRange: { min: lo, max: hi },
  };
}

/** Nearest feature point to a time, for the hover readout. Null when there are no points. */
export function nearestPoint(points, tsUs) {
  let best = null;
  for (const p of points) {
    if (!best || Math.abs(p.t - tsUs) < Math.abs(best.t - tsUs)) best = p;
  }
  return best;
}
