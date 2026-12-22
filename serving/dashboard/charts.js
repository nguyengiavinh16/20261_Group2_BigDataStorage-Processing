// Chart builders for the overview page. Pure functions: data in, SVG/HTML string out, so every
// number is unit-tested without a browser. Colours come from CSS classes (see styles.css).

import { MINUTE_US, esc } from "./lib.js";

export const HOUR_US = 60 * MINUTE_US;
export const DAY_US = 24 * HOUR_US;
export const SEVS = ["low", "medium", "high", "critical"];
export const RANGES = { "6H": 6 * HOUR_US, "24H": DAY_US, "3D": 3 * DAY_US, "7D": 7 * DAY_US };
export const VN_OFFSET_US = 7 * HOUR_US;
const PAD = { l: 46, r: 12, t: 12, b: 26 };
const SEV_VI = { low: "Thấp", medium: "Trung bình", high: "Cao", critical: "Nghiêm trọng" };

// ---------- aggregation ----------

export function bucketSizeFor(spanUs) {
  if (spanUs <= 6 * HOUR_US) return 10 * MINUTE_US;
  if (spanUs <= DAY_US) return HOUR_US;
  if (spanUs <= 3 * DAY_US) return 3 * HOUR_US;
  return 6 * HOUR_US;
}

/** Count alerts per time bucket, by severity, with mean risk and mean detection latency (s). */
export function bucketAlerts(alerts, fromUs, toUs, sizeUs) {
  const n = Math.max(1, Math.ceil((toUs - fromUs) / sizeUs));
  const buckets = Array.from({ length: n }, (_, i) => ({
    t: fromUs + i * sizeUs,
    low: 0, medium: 0, high: 0, critical: 0, total: 0, riskSum: 0, latSum: 0,
  }));
  for (const a of alerts) {
    const i = Math.floor((a.detected_at_ts_us - fromUs) / sizeUs);
    if (i < 0 || i >= n) continue;
    const b = buckets[i];
    b[a.severity] = (b[a.severity] ?? 0) + 1;
    b.total += 1;
    b.riskSum += a.risk_score;
    b.latSum += latencySeconds(a);
  }
  return buckets.map((b) => ({
    ...b,
    avgRisk: b.total ? b.riskSum / b.total : null,
    avgLatency: b.total ? b.latSum / b.total : null,
  }));
}

export function latencySeconds(a) {
  return Math.max(0, (a.detected_at_ts_us - a.window_end_ts_us) / 1e6);
}

/** 7 x 24 counts, Monday first, in Vietnam time (UTC+7). */
export function weekdayHour(alerts) {
  const m = Array.from({ length: 7 }, () => Array(24).fill(0));
  for (const a of alerts) {
    const d = new Date((a.detected_at_ts_us + VN_OFFSET_US) / 1000);
    m[(d.getUTCDay() + 6) % 7][d.getUTCHours()] += 1;
  }
  return m;
}

export function countBy(items, keyFn) {
  const m = new Map();
  for (const it of items) m.set(keyFn(it), (m.get(keyFn(it)) ?? 0) + 1);
  return [...m.entries()].map(([key, count]) => ({ key, count })).sort((a, b) => b.count - a.count || String(a.key).localeCompare(String(b.key)));
}

/** volume_z vs price change, from evidence when present, else from the reasons. */
export function scatterPoints(alerts) {
  const out = [];
  for (const a of alerts) {
    const reason = (code) => (a.reasons ?? []).find((r) => r.code === code)?.value;
    const x = a.evidence?.volume_z ?? reason("VOLUME_Z_HIGH");
    const y = a.evidence?.price_change_pct ?? reason("PRICE_SPIKE");
    if (typeof x === "number" && typeof y === "number") out.push({ x, y, sev: a.severity, risk: a.risk_score, label: `${a.symbol} · ${a.risk_score.toFixed(2)}` });
  }
  return out;
}

export function median(values) {
  if (!values.length) return null;
  const s = [...values].sort((p, q) => p - q);
  const mid = s.length >> 1;
  return s.length % 2 ? s[mid] : (s[mid - 1] + s[mid]) / 2;
}

/** Change vs the previous equal-length period, or null when the data does not reach back that far. */
export function periodDelta(alerts, fromUs, toUs, coverageFromUs) {
  const span = toUs - fromUs;
  if (coverageFromUs > fromUs - span) return null;
  const cur = alerts.filter((a) => a.detected_at_ts_us >= fromUs && a.detected_at_ts_us < toUs).length;
  const prev = alerts.filter((a) => a.detected_at_ts_us >= fromUs - span && a.detected_at_ts_us < fromUs).length;
  if (prev === 0) return null;
  return ((cur - prev) / prev) * 100;
}

// ---------- scales and axes ----------

export function niceMax(v) {
  if (!(v > 0)) return 1;
  const p = 10 ** Math.floor(Math.log10(v));
  const f = v / p;
  return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * p;
}

const lin = (d0, d1, r0, r1) => (v) => r0 + ((v - d0) / (d1 - d0 || 1)) * (r1 - r0);
const f1 = (n) => Number(n).toFixed(1);

export function fmtTick(tsUs, spanUs) {
  const d = new Date(tsUs / 1000);
  const p = (n) => String(n).padStart(2, "0");
  return spanUs <= 36 * HOUR_US ? `${p(d.getHours())}:${p(d.getMinutes())}` : `${p(d.getDate())}/${p(d.getMonth() + 1)}`;
}

function frame(W, H, label, inner) {
  return `<svg class="ov-svg" viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(label)}">${inner}</svg>`;
}

function yGrid(ticks, y, W, fmt = (v) => v) {
  return ticks
    .map((v) => `<line class="grid" x1="${PAD.l}" x2="${W - PAD.r}" y1="${f1(y(v))}" y2="${f1(y(v))}"/><text class="ax" x="${PAD.l - 6}" y="${f1(y(v))}" text-anchor="end" dominant-baseline="middle">${esc(fmt(v))}</text>`)
    .join("");
}

function xTicks(x, fromUs, toUs, H, n = 5) {
  const span = toUs - fromUs;
  return Array.from({ length: n }, (_, i) => {
    const t = fromUs + (span * i) / (n - 1);
    const anchor = i === 0 ? "start" : i === n - 1 ? "end" : "middle";
    return `<text class="ax" x="${f1(x(t))}" y="${H - 6}" text-anchor="${anchor}">${esc(fmtTick(t, span))}</text>`;
  }).join("");
}

const evenTicks = (max, n = 4) => Array.from({ length: n + 1 }, (_, i) => (max * i) / n);

// ---------- charts ----------

/** Alerts per bucket, stacked by severity. */
export function stackedBars(buckets, { W = 720, H = 250, fromUs, toUs }) {
  const max = niceMax(Math.max(...buckets.map((b) => b.total), 4));
  const x = lin(fromUs, toUs, PAD.l, W - PAD.r);
  const y = lin(0, max, H - PAD.b, PAD.t);
  const bw = Math.max(2, ((W - PAD.l - PAD.r) / buckets.length) * 0.78);
  const bars = buckets
    .map((b) => {
      let top = H - PAD.b;
      const tip = `${fmtTick(b.t, toUs - fromUs)}: ${b.total} cảnh báo`;
      return SEVS.map((s) => {
        const h = (b[s] / max) * (H - PAD.b - PAD.t);
        top -= h;
        return b[s] ? `<rect class="b-${s}" x="${f1(x(b.t) + 1)}" y="${f1(top)}" width="${f1(bw)}" height="${f1(h)}"><title>${esc(tip)} · ${SEV_VI[s]} ${b[s]}</title></rect>` : "";
      }).join("");
    })
    .join("");
  return frame(W, H, "Số cảnh báo theo thời gian, chia theo mức độ", yGrid(evenTicks(max), y, W, (v) => Math.round(v)) + bars + xTicks(x, fromUs, toUs, H));
}

/** Line over time; null values break the line. refs are dashed reference levels. */
export function lineChart(points, { W = 720, H = 230, fromUs, toUs, yMax = 1, refs = [], fmt = (v) => v.toFixed(1) }) {
  const x = lin(fromUs, toUs, PAD.l, W - PAD.r);
  const y = lin(0, yMax, H - PAD.b, PAD.t);
  let d = "";
  let pen = false;
  for (const p of points) {
    if (p.v == null) { pen = false; continue; }
    d += `${pen ? "L" : "M"}${f1(x(p.t))},${f1(y(p.v))}`;
    pen = true;
  }
  const dots = points.filter((p) => p.v != null).map((p) => `<circle class="dot-live" cx="${f1(x(p.t))}" cy="${f1(y(p.v))}" r="2.6"><title>${esc(fmtTick(p.t, toUs - fromUs))}: ${esc(fmt(p.v))}</title></circle>`).join("");
  const refLines = refs.map((r) => `<line class="ref" x1="${PAD.l}" x2="${W - PAD.r}" y1="${f1(y(r))}" y2="${f1(y(r))}"/>`).join("");
  return frame(W, H, "Đường theo thời gian", yGrid(evenTicks(yMax), y, W, fmt) + refLines + `<path class="line-live" d="${d}"/>` + dots + xTicks(x, fromUs, toUs, H));
}

export function sparkline(values, { W = 120, H = 34 } = {}) {
  const v = values.filter((n) => n != null);
  if (v.length < 2) return `<svg class="spark" viewBox="0 0 ${W} ${H}" aria-hidden="true"></svg>`;
  const lo = Math.min(...v);
  const hi = Math.max(...v);
  const x = lin(0, values.length - 1, 1, W - 1);
  const y = lin(lo, hi === lo ? lo + 1 : hi, H - 3, 3);
  const pts = values.map((n, i) => (n == null ? null : [x(i), y(n)])).filter(Boolean);
  const line = pts.map(([px, py], i) => `${i ? "L" : "M"}${f1(px)},${f1(py)}`).join("");
  const area = `${line}L${f1(pts.at(-1)[0])},${H}L${f1(pts[0][0])},${H}Z`;
  return `<svg class="spark" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" aria-hidden="true"><path class="spark-area" d="${area}"/><path class="spark-line" d="${line}"/></svg>`;
}

/** categories: [{label, low, medium, high, critical}] drawn as 4 bars per category. */
export function groupedBars(categories, { W = 520, H = 250 }) {
  const max = niceMax(Math.max(...categories.flatMap((c) => SEVS.map((s) => c[s] ?? 0)), 4));
  const y = lin(0, max, H - PAD.b - 14, PAD.t);
  const groupW = (W - PAD.l - PAD.r) / Math.max(1, categories.length);
  const bw = Math.min(22, (groupW * 0.8) / 4);
  const groups = categories
    .map((c, gi) => {
      const x0 = PAD.l + gi * groupW + (groupW - bw * 4) / 2;
      const bars = SEVS.map((s, si) => {
        const v = c[s] ?? 0;
        const top = y(v);
        return `<rect class="b-${s}" x="${f1(x0 + si * bw)}" y="${f1(top)}" width="${f1(bw - 1)}" height="${f1(y(0) - top)}"><title>${esc(c.label)} · ${SEV_VI[s]}: ${v}</title></rect>`;
      }).join("");
      return `${bars}<text class="ax" x="${f1(PAD.l + gi * groupW + groupW / 2)}" y="${H - 8}" text-anchor="middle">${esc(c.label)}</text>`;
    })
    .join("");
  return frame(W, H, "Số cảnh báo theo loại và mức độ", yGrid(evenTicks(max), y, W, (v) => Math.round(v)) + groups);
}

/** Dots on numeric axes. points: [{x, y, sev, risk, label}] */
export function scatter(points, { W = 520, H = 250, xLabel = "", yLabel = "" }) {
  const xs = points.map((p) => p.x);
  const ys = points.map((p) => p.y);
  const pad = (lo, hi) => { const m = (hi - lo) * 0.06 || 1; return [lo - m, hi + m]; };
  const [x0, x1] = pad(Math.min(...xs), Math.max(...xs));
  const [y0, y1] = pad(Math.min(...ys), Math.max(...ys));
  const x = lin(x0, x1, PAD.l, W - PAD.r);
  const y = lin(y0, y1, H - PAD.b - 12, PAD.t + 12);
  const yt = evenTicks(1, 4).map((f) => y0 + f * (y1 - y0));
  const xt = evenTicks(1, 4).map((f) => x0 + f * (x1 - x0));
  const grid = yt.map((v) => `<line class="grid" x1="${PAD.l}" x2="${W - PAD.r}" y1="${f1(y(v))}" y2="${f1(y(v))}"/><text class="ax" x="${PAD.l - 6}" y="${f1(y(v))}" text-anchor="end" dominant-baseline="middle">${Math.round(v)}</text>`).join("");
  const xl = xt.map((v) => `<text class="ax" x="${f1(x(v))}" y="${H - 14}" text-anchor="middle">${Math.round(v)}</text>`).join("");
  const dots = points.map((p) => `<circle class="dot s-${p.sev}" cx="${f1(x(p.x))}" cy="${f1(y(p.y))}" r="${f1(3 + p.risk * 3)}"><title>${esc(p.label)}</title></circle>`).join("");
  const labels = `<text class="ax" x="${(PAD.l + W - PAD.r) / 2}" y="${H - 1}" text-anchor="middle">${esc(xLabel)}</text><text class="ax" x="10" y="${H / 2}" text-anchor="middle" transform="rotate(-90 10 ${H / 2})">${esc(yLabel)}</text>`;
  return frame(W, H, "Phân tán khối lượng và biến động giá", grid + xl + dots + labels);
}

/** 7 x 24 matrix of counts, Monday first. */
export function heatmap(matrix, { W = 900, H = 230 } = {}) {
  const days = ["T2", "T3", "T4", "T5", "T6", "T7", "CN"];
  const left = 34;
  const top = 6;
  const cw = (W - left - 8) / 24;
  const ch = (H - top - 24) / 7;
  const max = Math.max(1, ...matrix.flat());
  const cells = matrix
    .map((row, r) => row.map((v, c) => `<rect class="heat" style="--v:${(v / max).toFixed(3)}" x="${f1(left + c * cw + 1)}" y="${f1(top + r * ch + 1)}" width="${f1(cw - 2)}" height="${f1(ch - 2)}" rx="2"><title>${days[r]} ${String(c).padStart(2, "0")}:00 · ${v} cảnh báo</title></rect>`).join(""))
    .join("");
  const rows = days.map((d, r) => `<text class="ax" x="${left - 6}" y="${f1(top + r * ch + ch / 2)}" text-anchor="end" dominant-baseline="middle">${d}</text>`).join("");
  const hours = [0, 3, 6, 9, 12, 15, 18, 21].map((h) => `<text class="ax" x="${f1(left + h * cw + cw / 2)}" y="${H - 6}" text-anchor="middle">${String(h).padStart(2, "0")}</text>`).join("");
  return frame(W, H, "Bản đồ nhiệt cảnh báo theo thứ và giờ (giờ Việt Nam)", cells + rows + hours);
}

/** values in seconds; the last bin is open ended. */
export function histogram(values, { edges = [0, 1, 2, 3, 4, 5, 7, 10], W = 520, H = 230 }) {
  const counts = Array(edges.length).fill(0);
  for (const v of values) {
    let i = edges.findIndex((e, k) => v >= e && (k === edges.length - 1 || v < edges[k + 1]));
    counts[i < 0 ? 0 : i] += 1;
  }
  const max = niceMax(Math.max(...counts, 4));
  const y = lin(0, max, H - PAD.b, PAD.t);
  const bw = (W - PAD.l - PAD.r) / edges.length;
  const bars = counts
    .map((c, i) => {
      const lab = i === edges.length - 1 ? `≥${edges[i]}s` : `${edges[i]}–${edges[i + 1]}s`;
      return `<rect class="b-medium" x="${f1(PAD.l + i * bw + 2)}" y="${f1(y(c))}" width="${f1(bw - 4)}" height="${f1(H - PAD.b - y(c))}"><title>${lab}: ${c}</title></rect><text class="ax" x="${f1(PAD.l + i * bw + bw / 2)}" y="${H - 8}" text-anchor="middle">${lab}</text>`;
    })
    .join("");
  return { svg: frame(W, H, "Phân bố độ trễ phát hiện", yGrid(evenTicks(max), y, W, (v) => Math.round(v)) + bars), counts };
}

/** Horizontal bars as HTML (accessible, wraps text). rows: [{label, value, sev?}] */
export function hbars(rows) {
  const max = Math.max(1, ...rows.map((r) => r.value));
  if (!rows.length) return "";
  return `<ul class="hbars">${rows.map((r) => `<li class="${r.sev ? `sev-${esc(r.sev)}` : ""}"><span class="hb-label">${esc(r.label)}</span><span class="hb-track"><span class="hb-fill" style="width:${((r.value / max) * 100).toFixed(1)}%"></span></span><span class="hb-val">${esc(r.value)}</span></li>`).join("")}</ul>`;
}

/** Counts remain separate for each symbol and venue. */
export function assetSummary(alerts) {
  const groups = new Map();
  for (const alert of alerts) {
    const key = JSON.stringify([alert.symbol, alert.exchange]);
    const row = groups.get(key) ?? {symbol: alert.symbol, exchange: alert.exchange, count: 0, maxRisk: 0};
    row.count++;
    if (Number.isFinite(alert.risk_score)) row.maxRisk = Math.max(row.maxRisk, alert.risk_score);
    groups.set(key, row);
  }
  return [...groups.values()].sort((a, b) => b.count - a.count || b.maxRisk - a.maxRisk || a.symbol.localeCompare(b.symbol) || a.exchange.localeCompare(b.exchange));
}

/** Left axis: alert count. Right axis: risk in [0,1]. Missing risk breaks the path. */
export function alertRiskChart(buckets, {W = 720, H = 250, fromUs, toUs}) {
  const x = lin(fromUs, toUs, PAD.l, W - PAD.r);
  const y = lin(0, 1, H - PAD.b, PAD.t);
  let path = "", pen = false;
  for (const bucket of buckets) {
    if (!Number.isFinite(bucket.avgRisk)) { pen = false; continue; }
    path += `${pen ? "L" : "M"}${f1(x(bucket.t))},${f1(y(bucket.avgRisk))}`;
    pen = true;
  }
  const right = [0, .5, 1].map(v => `<text class="ax" x="${W - 2}" y="${f1(y(v))}" text-anchor="end">${v.toFixed(1)}</text>`).join("");
  return stackedBars(buckets, {W, H, fromUs, toUs}).replace("</svg>",
    `<path class="line-live" d="${path}"/>${right}<text class="ax" x="${PAD.l}" y="10">trái: số cảnh báo · phải: điểm rủi ro</text></svg>`);
}

/** One row per market and UTC date, all 24 hours; missing values remain distinct from zero. */
export function volumeHeatmap(rows) {
  const groups = new Map();
  for (const row of rows) {
    const stamp = new Date(row.hour);
    if (!Number.isFinite(stamp.getTime())) continue;
    const date = stamp.toISOString().slice(0, 10);
    const key = JSON.stringify([row.symbol, row.exchange, date]);
    const market = groups.get(key) ?? {symbol: row.symbol, exchange: row.exchange, date, hours: new Map()};
    market.hours.set(stamp.getUTCHours(), row);
    groups.set(key, market);
  }
  const body = [...groups.values()].map(row => `<tr><th>${esc(row.symbol)} · ${esc(row.exchange)}<br>${esc(row.date)}</th>${Array.from({length: 24}, (_, hour) => {
    const cell = row.hours.get(hour);
    if (!cell || !Number.isFinite(cell.volume_z)) return '<td class="matrix-missing">—</td>';
    const intensity = Math.min(.9, .08 + Math.abs(cell.volume_z) / 20);
    return `<td class="matrix-value" style="background:rgba(37,99,235,${intensity})" title="${esc(cell.windows)} cửa sổ">${cell.volume_z.toFixed(1)}</td>`;
  }).join("")}</tr>`).join("");
  return `<div class="matrix-scroll"><table class="ov-table volume-matrix"><thead><tr><th>Thị trường · ngày UTC</th>${Array.from({length: 24}, (_, h) => `<th>${String(h).padStart(2, "0")}</th>`).join("")}</tr></thead><tbody>${body}</tbody></table></div>`;
}

/** Price, actual USD volume and signed volume_z. Gaps and missing baselines stay visible. */
export function priceChart(features, alerts, { W = 760, H = 330, x0, x1 }) {
  features = features.filter(f => Number.isFinite(f.close) && Number.isFinite(f.window_start_ts_us) && f.window_start_ts_us >= x0 && f.window_start_ts_us < x1)
    .slice().sort((a, b) => a.window_start_ts_us - b.window_start_ts_us);
  const split = H - PAD.b - 132;
  const x = lin(x0, x1, PAD.l, W - PAD.r);
  const closes = features.map((f) => f.close);
  const lo = closes.length ? Math.min(...closes) : 0;
  const hi = closes.length ? Math.max(...closes) : 1;
  const m = (hi - lo) * 0.08 || Math.abs(hi) * 0.01 || 1;
  const y = lin(lo - m, hi + m, split, PAD.t);
  const pts = features.map((f) => ({ t: f.window_start_ts_us, x: x(f.window_start_ts_us + MINUTE_US / 2), y: y(f.close), f }));
  const line = pts.map((p, i) => `${i && p.t - pts[i - 1].t <= MINUTE_US ? "L" : "M"}${f1(p.x)},${f1(p.y)}`).join("");
  const zRows = features.filter(f => Number.isFinite(f.volume_z));
  const zmax = Math.max(3, ...zRows.map(f => Math.abs(f.volume_z)));
  const volumeTop = split + 18, volumeBottom = split + 59;
  const volumeRows = features.filter(f => Number.isFinite(f.volume_usd) && f.volume_usd >= 0);
  const vmax = Math.max(1, ...volumeRows.map(f => f.volume_usd));
  const vy = lin(0, vmax, volumeBottom, volumeTop);
  const zTop = split + 83;
  const zBottom = H - PAD.b;
  const zy = lin(-zmax, zmax, zBottom, zTop);
  const bw = Math.max(1.2, ((W - PAD.l - PAD.r) / Math.max(1, features.length)) * 0.8);
  const volumes = volumeRows.map(f => `<rect class="volume-usd" x="${f1(x(f.window_start_ts_us + MINUTE_US / 2) - bw / 2)}" y="${f1(vy(f.volume_usd))}" width="${f1(bw)}" height="${f1(volumeBottom - vy(f.volume_usd))}"><title>Volume USD: ${esc(f.volume_usd)}</title></rect>`).join("");
  const bars = zRows
    .map((f) => {
      const v = f.volume_z;
      const a = zy(Math.max(v, 0));
      const b = zy(Math.min(v, 0));
      return `<rect class="${v >= 0 ? "z-pos" : "z-neg"}" x="${f1(x(f.window_start_ts_us + MINUTE_US / 2) - bw / 2)}" y="${f1(a)}" width="${f1(bw)}" height="${f1(Math.max(0.5, b - a))}"/>`;
    })
    .join("");
  const marks = alerts
    .filter((a) => a.window_start_ts_us >= x0 && a.window_start_ts_us <= x1)
    .map((a) => `<g class="marker sev-${esc(a.severity)}"><line x1="${f1(x(a.window_start_ts_us))}" x2="${f1(x(a.window_start_ts_us))}" y1="${PAD.t}" y2="${split}"/><circle cx="${f1(x(a.window_start_ts_us))}" cy="${PAD.t + 6}" r="4.5"><title>${esc(a.alert_type)} · ${a.risk_score.toFixed(2)}</title></circle></g>`)
    .join("");
  const pTicks = [lo, (lo + hi) / 2, hi].map((v) => `<text class="ax" x="${PAD.l - 6}" y="${f1(y(v))}" text-anchor="end" dominant-baseline="middle">${Number(v).toPrecision(4)}</text>`).join("");
  const svg = frame(
    W, H, "Giá đóng cửa, volume USD và z-score",
    `${pTicks}<path class="line-live" d="${line}"/>${marks}${volumes}` +
      `<line class="ref" x1="${PAD.l}" x2="${W - PAD.r}" y1="${f1(zy(0))}" y2="${f1(zy(0))}"/>${bars}` +
      `<text class="ax" x="${PAD.l}" y="${f1(volumeTop - 4)}">Volume USD${volumeRows.length ? "" : " —"}</text>` +
      `<text class="ax" x="${PAD.l}" y="${f1(zTop - 4)}">z-score${zRows.length ? "" : " —"}</text>` + xTicks(x, x0, x1, H),
  );
  return { svg, points: pts, plot: { W, left: PAD.l, right: W - PAD.r } };
}
