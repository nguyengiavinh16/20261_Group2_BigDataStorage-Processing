// Overview page (#/overview): KPI cards with sparklines and a dozen charts built from /alerts,
// /cases and /symbols/{s}/features. No new API endpoints.

import * as C from "./charts.js";
import * as L from "./lib.js";

const esc = L.esc;
const REFRESH_MS = 60_000;
const PRICE_RANGES = { "1H": C.HOUR_US, "6H": 6 * C.HOUR_US, "24H": C.DAY_US };
const PAGES = 3; // up to 3 x 500 alerts
const FULL = { W: 1100, H: 260 }; // viewBox ~ rendered width, so axis text stays 11px
const HALF = { W: 540, H: 240 };

const chips = (name, values, current) =>
  `<div class="chips" role="radiogroup" aria-label="${esc(name)}">${values
    .map((v) => `<button type="button" class="chip" role="radio" data-${name}="${esc(v)}" aria-checked="${v === current}">${esc(v)}</button>`)
    .join("")}</div>`;

async function loadAlerts(getJSON, fromUs) {
  let items = [];
  let cursor = null;
  for (let i = 0; i < PAGES; i++) {
    const q = `/alerts?limit=500&from_ts_us=${fromUs}${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`;
    const page = await getJSON(q);
    items = items.concat(page.items);
    cursor = page.next_cursor;
    if (!cursor) break;
  }
  const oldest = items.length ? Math.min(...items.map((a) => a.detected_at_ts_us)) : fromUs;
  return { items, coverageFromUs: cursor ? oldest : fromUs, truncated: Boolean(cursor) };
}

function panel(title, body, { span = 1, note = "" } = {}) {
  return `<section class="panel ov-panel ${span === 2 ? "span-2" : ""}"><h2>${esc(title)}</h2>${note ? `<p class="ov-note">${esc(note)}</p>` : ""}${body}</section>`;
}

function kpi(label, value, sub, series, cls = "") {
  return `<div class="ov-kpi ${cls}"><div class="ov-kpi-label">${esc(label)}</div><div class="ov-kpi-value">${esc(value)}</div><div class="ov-kpi-sub">${sub}</div>${C.sparkline(series)}</div>`;
}

export async function renderOverview({ view, getJSON, emptyState }) {
  const state = { range: "24H", prange: "6H", symbol: null, data: null, alive: true };

  view.innerHTML = `<section class="page ov">
    <div class="page-head"><div><h1>Tổng quan</h1><p class="muted" id="ov-sub">Đang tải…</p></div>
    <div class="ov-controls">${chips("range", Object.keys(C.RANGES), state.range)}<button type="button" class="more" id="ov-refresh">Làm mới</button></div></div>
    <div id="ov-body"></div></section>`;
  const body = view.querySelector("#ov-body");
  const sub = view.querySelector("#ov-sub");

  async function load() {
    let now = Date.now() * 1000;
    const replay = new URLSearchParams(globalThis.location?.search ?? "").get("mode") === "replay";
    if (replay) {
      const latest = await getJSON("/alerts?limit=1");
      if (latest.items.length) now = latest.items[0].detected_at_ts_us + 1;
    }
    state.now = now;
    state.replay = replay;
    state.data = await loadAlerts(getJSON, now - C.RANGES["7D"] * 2);
  }

  function windowed() {
    const to = state.now;
    const from = to - C.RANGES[state.range];
    const items = state.data.items.filter((a) => a.detected_at_ts_us >= from && a.detected_at_ts_us <= to);
    return { from, to, items };
  }

  function draw() {
    const { from, to, items } = windowed();
    if (!state.data.items.length) {
      body.innerHTML = emptyState("Chưa có cảnh báo", "Khi detector phát cảnh báo, các biểu đồ sẽ xuất hiện ở đây.");
      sub.textContent = "Không có dữ liệu trong 14 ngày gần nhất.";
      return;
    }
    const size = C.bucketSizeFor(to - from);
    const buckets = C.bucketAlerts(items, from, to, size);
    const lat = items.map(C.latencySeconds);
    const critical = items.filter((a) => a.severity === "critical").length;
    const delta = C.periodDelta(state.data.items, from, to, state.data.coverageFromUs);
    const deltaTxt = delta == null ? "chưa đủ dữ liệu kỳ trước" : `${delta >= 0 ? "▲" : "▼"} ${Math.abs(delta).toFixed(0)}% so với kỳ trước`;
    const bySymbol = C.countBy(items, (a) => a.symbol);
    const medLat = C.median(lat);
    sub.textContent = `${items.length} cảnh báo trong ${state.range}${state.data.truncated ? " (mẫu gồm cảnh báo mới nhất)" : ""} · ${state.replay ? "thời gian replay" : "cập nhật"} ${L.fmtClock(state.now)}`;

    const typeRows = C.countBy(items, (a) => a.alert_type).map(({ key }) => ({
      label: L.alertTypeLabel(key),
      ...Object.fromEntries(C.SEVS.map((s) => [s, items.filter((a) => a.alert_type === key && a.severity === s).length])),
    }));
    const scat = C.scatterPoints(items);
    const hist = C.histogram(lat, HALF);
    const reasons = L.groupReasons(items).slice(0, 8).map((r) => ({ label: L.reasonLabel(r.code), value: r.count }));
    const none = '<p class="muted">Chưa đủ dữ liệu.</p>';

    body.innerHTML = `
      <div class="ov-kpis">
        ${kpi("Cảnh báo", items.length, deltaTxt, buckets.map((b) => b.total))}
        ${kpi("Nghiêm trọng", critical, `${items.length ? ((critical / items.length) * 100).toFixed(0) : 0}% tổng`, buckets.map((b) => b.critical), "is-critical")}
        ${kpi("Điểm rủi ro TB", items.length ? (items.reduce((s, a) => s + a.risk_score, 0) / items.length).toFixed(2) : "–", "trung bình theo cảnh báo", buckets.map((b) => b.avgRisk))}
        ${kpi("Mã bị cảnh báo", bySymbol.length, bySymbol[0] ? `nhiều nhất: ${esc(bySymbol[0].key)}` : "", [])}
        ${kpi("Độ trễ trung vị", medLat == null ? "–" : `${medLat.toFixed(1)}s`, "từ cuối cửa sổ tới cảnh báo", buckets.map((b) => b.avgLatency))}
      </div>
      <div class="ov-grid">
        <section class="panel ov-panel span-2" id="price-panel"></section>
        ${panel("Cảnh báo theo thời gian", `<div class="legend">${C.SEVS.map((s) => `<span class="sev-${s}"><i></i>${esc(L.SEVERITY_LABEL[s])}</span>`).join("")}</div>${C.stackedBars(buckets, { ...FULL, fromUs: from, toUs: to })}`, { span: 2, note: "Mỗi cột là một khoảng thời gian, chia theo mức độ." })}
        ${panel("Điểm rủi ro trung bình theo thời gian", C.lineChart(buckets.map((b) => ({ t: b.t, v: b.avgRisk })), { ...HALF, fromUs: from, toUs: to, yMax: 1, refs: [0.5, 0.7, 0.9], fmt: (v) => v.toFixed(2) }), { note: "Đường nét đứt: ngưỡng trung bình 0.5, cao 0.7, nghiêm trọng 0.9." })}
        ${panel("Loại cảnh báo theo mức độ", typeRows.length ? `<div class="legend">${C.SEVS.map((s) => `<span class="sev-${s}"><i></i>${esc(L.SEVERITY_LABEL[s])}</span>`).join("")}</div>${C.groupedBars(typeRows, HALF)}` : none)}
        ${panel("Khối lượng và biến động giá", scat.length ? C.scatter(scat, { ...HALF, xLabel: "volume z-score", yLabel: "thay đổi giá (%)" }) : none, { note: "Mỗi chấm là một cảnh báo; chấm to hơn là rủi ro cao hơn." })}
        ${panel("Độ trễ phát hiện", hist.svg, { note: "Số cảnh báo theo giây từ cuối cửa sổ tới lúc phát." })}
        ${panel("Khi nào cảnh báo nhiều nhất?", C.heatmap(C.weekdayHour(state.data.items.filter((x) => x.detected_at_ts_us >= to - C.RANGES["7D"] && x.detected_at_ts_us <= to)), { W: FULL.W, H: 240 }), { span: 2, note: "7 ngày gần nhất, theo thứ và giờ Việt Nam; ô đậm hơn là nhiều cảnh báo hơn." })}
        ${panel("Mã bị cảnh báo nhiều nhất", `<table class="ov-table"><thead><tr><th>Mã</th><th>Sàn</th><th>Số cảnh báo</th><th>Rủi ro cao nhất</th></tr></thead><tbody>${bySymbol.slice(0, 8).map(({ key, count }) => { const max = Math.max(...items.filter((a) => a.symbol === key).map((a) => a.risk_score)); return `<tr><td><a href="#/cases">${esc(key)}</a></td><td>${esc(items.find((a) => a.symbol === key).exchange)}</td><td>${count}</td><td><span class="sev-${L.severityFromScore(max)} pill">${max.toFixed(2)}</span></td></tr>`; }).join("")}</tbody></table>`)}
        ${panel("Lý do kích hoạt", C.hbars(reasons) || none)}
      </div>`;
    drawPrice(bySymbol.map((s) => s.key), items);
  }

  async function drawPrice(symbols, items) {
    const box = body.querySelector("#price-panel");
    if (!box) return;
    if (!state.symbol || !symbols.includes(state.symbol)) state.symbol = symbols[0];
    const exchange = items.find((a) => a.symbol === state.symbol)?.exchange ?? "ALL";
    const to = state.now;
    const from = to - PRICE_RANGES[state.prange];
    box.innerHTML = `<h2>Giá và khối lượng của một mã</h2><div class="ov-controls">
      <select id="ov-symbol" aria-label="Chọn mã">${symbols.map((s) => `<option ${s === state.symbol ? "selected" : ""}>${esc(s)}</option>`).join("")}</select>
      ${chips("prange", Object.keys(PRICE_RANGES), state.prange)}</div>
      <div id="price-chart"><p class="muted">Đang tải giá…</p></div><p class="chart-hint" id="price-hint"></p>
      <p class="ov-note">Phần trên: giá đóng cửa, chấm là cảnh báo. Phần dưới: volume z-score (xanh dương cao hơn nền, cam thấp hơn nền).</p>`;
    let features = [];
    try {
      const qs = `exchange=${encodeURIComponent(exchange)}&from_ts_us=${from}&to_ts_us=${to}&limit=2000`;
      features = (await getJSON(`/symbols/${encodeURIComponent(state.symbol)}/features?${qs}`)).items;
    } catch (err) {
      box.querySelector("#price-chart").innerHTML = `<p class="muted">Không tải được giá: ${esc(err.message)}</p>`;
      return;
    }
    if (!state.alive || !box.isConnected) return;
    const holder = box.querySelector("#price-chart");
    if (features.length < 2) {
      holder.innerHTML = '<p class="muted">Chưa có đủ dữ liệu giá trong khoảng này.</p>';
      return;
    }
    const chart = C.priceChart(features, items.filter((a) => a.symbol === state.symbol), { ...FULL, H: 340, x0: from, x1: to });
    holder.innerHTML = chart.svg;
    const hint = box.querySelector("#price-hint");
    const svg = holder.querySelector("svg");
    svg.addEventListener("pointermove", (e) => {
      const r = svg.getBoundingClientRect();
      const px = ((e.clientX - r.left) / r.width) * chart.plot.W;
      const t = from + ((px - chart.plot.left) / (chart.plot.right - chart.plot.left)) * (to - from);
      const p = L.nearestPoint(chart.points, t);
      if (p) hint.textContent = `${L.fmtClock(p.t)} · đóng cửa ${Number(p.f.close).toPrecision(5)} · volume z ${p.f.volume_z == null ? "–" : p.f.volume_z.toFixed(1)} · khối lượng ${L.fmtUsd(p.f.volume_usd)}`;
    });
    svg.addEventListener("pointerleave", () => { hint.textContent = ""; });
  }

  async function refresh() {
    try {
      await load();
      if (state.alive) draw();
    } catch (err) {
      body.innerHTML = emptyState("Không tải được dữ liệu", err.message ?? "Lỗi không xác định");
    }
  }

  const onClick = (e) => {
    const t = e.target.closest("button");
    if (!t) return;
    if (t.dataset.range) { state.range = t.dataset.range; view.querySelectorAll("[data-range]").forEach((b) => b.setAttribute("aria-checked", b === t)); draw(); }
    else if (t.dataset.prange) { state.prange = t.dataset.prange; const { items } = windowed(); drawPrice(C.countBy(items, (a) => a.symbol).map((s) => s.key), items); }
    else if (t.id === "ov-refresh") refresh();
  };
  const onChange = (e) => {
    if (e.target.id !== "ov-symbol") return;
    state.symbol = e.target.value;
    const { items } = windowed();
    drawPrice(C.countBy(items, (a) => a.symbol).map((s) => s.key), items);
  };
  view.addEventListener("click", onClick);
  view.addEventListener("change", onChange);

  await refresh();
  const timer = setInterval(refresh, REFRESH_MS);
  return () => {
    state.alive = false;
    clearInterval(timer);
    view.removeEventListener("click", onClick);
    view.removeEventListener("change", onChange);
  };
}
