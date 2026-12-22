// CryptoGuard dashboard (MLS-05 feed + case page, MLS-07 wallet page). Vanilla ES modules.
// Routes (hash): #/feed · #/overview · #/cases · #/cases/<case_id> · #/wallets/<address>

import { ApiError, DEMO, connectLive, getJSON } from "./api.js";
import * as L from "./lib.js";
import { renderOverview } from "./overview.js";
import { renderMarket, renderQuality } from "./market.js";
import { renderModel } from "./model.js";

const view = document.getElementById("view");
const statusEl = document.getElementById("status");
const statusText = document.getElementById("status-text");
const toasts = document.getElementById("toasts");
const walletForm = document.getElementById("wallet-form");
const walletInput = document.getElementById("wallet-input");
const reduceMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
const FEED_KEEP = 300;
const shouldToast = L.createToastFilter(FEED_KEEP);
const LEDGER_SHOW = 150;
const STATUS_TEXT = {
  connecting: "Connecting",
  live: "Live",
  reconnecting: "Reconnecting…",
  demo: "Sample data",
  replay: "Historical replay",
};

// ---------- shared live store ----------

const store = {
  alerts: [], // newest first, merged from REST and WebSocket
  nextCursor: null,
  listeners: new Set(), // fn(alert) for every new live alert
  loaded: false,
};

function onLiveAlert(fn) {
  store.listeners.add(fn);
  return () => store.listeners.delete(fn);
}

function ingest(alert, { fresh }) {
  const before = store.alerts.find((a) => a.alert_id === alert.alert_id);
  store.alerts = L.mergeAlert(store.alerts, alert, FEED_KEEP);
  if (fresh && !before) {
    for (const fn of store.listeners) fn(alert);
    if (shouldToast(alert)) toast(alert);
  }
}

function setStatus(state) {
  statusEl.dataset.state = state;
  statusText.textContent = STATUS_TEXT[state] ?? state;
  document.getElementById("demo-banner").hidden = state !== "demo";
}

async function bootstrap() {
  if (!DEMO) {
    try {
      const cfg = await getJSON("/settings");
      document.getElementById("grafana-link").href = cfg.grafana_url;
    } catch { /* dashboard remains usable if settings are temporarily unavailable */ }
    const params = new URLSearchParams(location.search);
    if (params.get("mode") === "replay") {
      const banner = document.getElementById("replay-banner");
      banner.hidden = false;
      banner.textContent = `Historical replay data · run ${params.get("replay_run_id") ?? "not selected"}`;
    }
  }
  setStatus(DEMO ? "demo" : "connecting");
  connectLive({
    onState: setStatus,
    onAlert: (alert) => ingest(alert, { fresh: true }),
  });
  try {
    const page = await getJSON("/alerts?limit=100");
    store.alerts = L.mergeAlerts([], page.items, FEED_KEEP);
    store.nextCursor = page.next_cursor;
  } catch (err) {
    console.warn("initial alert load failed", err);
  }
  store.loaded = true;
  route();
}

// ---------- helpers ----------

const esc = L.esc;

function animateNumber(el, to) {
  const from = Number(el.dataset.value ?? 0);
  el.dataset.value = String(to);
  if (reduceMotion || from === to) {
    el.textContent = String(to);
    return;
  }
  const t0 = performance.now();
  const dur = 700;
  const step = (now) => {
    const k = L.easeOutCubic((now - t0) / dur);
    el.textContent = String(Math.round(from + (to - from) * k));
    if (now - t0 < dur) requestAnimationFrame(step);
  };
  requestAnimationFrame(step);
}

function ringHTML(score, size = 120) {
  const { circumference, offset } = L.ringGeometry(score, 44);
  return `
    <div class="ring sev-${L.severityFromScore(score)}" style="--size:${size}px">
      <svg viewBox="0 0 120 120" aria-hidden="true">
        <circle class="ring-track" cx="60" cy="60" r="44"/>
        <circle class="ring-value" cx="60" cy="60" r="44"
          stroke-dasharray="${circumference.toFixed(2)}"
          stroke-dashoffset="${circumference.toFixed(2)}"
          data-offset="${offset.toFixed(2)}"/>
      </svg>
      <div class="ring-label"><span class="ring-score">${L.fmtScore(score)}</span><span class="ring-unit">risk</span></div>
    </div>`;
}

/** Start ring animations after the markup is in the DOM (one frame later). */
function animateRings(root = view) {
  requestAnimationFrame(() => {
    root.querySelectorAll(".ring-value[data-offset]").forEach((c) => {
      c.style.strokeDashoffset = c.dataset.offset;
    });
    root.querySelectorAll("[data-width]").forEach((b) => {
      b.style.width = `${b.dataset.width}%`;
    });
  });
}

function notice(title, body, sev = "medium") {
  const el = document.createElement("div");
  el.className = `toast sev-${sev}`;
  el.innerHTML = `<span class="toast-title">${esc(title)}</span><span class="toast-body">${esc(body)}</span>`;
  toasts.prepend(el);
  while (toasts.children.length > 3) toasts.lastElementChild.remove();
  setTimeout(() => el.classList.add("is-leaving"), 5000);
  setTimeout(() => el.remove(), 5600);
}

function toast(alert) {
  const el = document.createElement("a");
  el.className = "toast sev-critical";
  el.href = `#/cases/${encodeURIComponent(alert.case_id)}`;
  el.innerHTML = `
    <span class="toast-title">Critical · ${esc(alert.symbol)}</span>
    <span class="toast-body">${esc(L.alertTypeLabel(alert.alert_type))} · score ${L.fmtScore(alert.risk_score)} · ${esc(alert.exchange)}</span>`;
  toasts.prepend(el);
  while (toasts.children.length > 3) toasts.lastElementChild.remove();
  setTimeout(() => el.classList.add("is-leaving"), 6000);
  setTimeout(() => el.remove(), 6600);
}

function entryHTML(a, fresh, count = 1) {
  const reasons = (a.reasons ?? []).slice(0, 3).map((r) => {
    const v = typeof r.value === "number" ? ` · ${r.value.toFixed(2)}` : "";
    return `<li>${esc(L.reasonLabel(r.code))}<span class="reason-value">${esc(v)}</span></li>`;
  });
  return `
    <li class="entry sev-${esc(a.severity)}${fresh ? " is-new" : ""}" data-id="${esc(a.alert_id)}">
      <a class="entry-link" href="#/cases/${encodeURIComponent(a.case_id)}">
        <span class="sev-rule" aria-hidden="true"></span>
        <div class="entry-body">
          <div class="entry-head">
            <strong class="symbol">${esc(a.symbol)}</strong>
            <span class="alert-type">${esc(L.alertTypeLabel(a.alert_type))}</span>
            ${count > 1 ? `<span class="venue" title="Showing the highest-scoring alert. Open the case for details.">${count} alerts</span>` : ""}
            <span class="venue">${esc(a.exchange)}</span>
          </div>
          <ul class="reasons">${reasons.join("")}</ul>
        </div>
        <div class="entry-side">
          <span class="entry-risk">${L.fmtScore(a.risk_score)}</span>
          <span class="entry-sev">${esc(L.SEVERITY_LABEL[a.severity] ?? a.severity)}</span>
          <time>${L.fmtClock(a.detected_at_ts_us)}</time>
        </div>
      </a>
    </li>`;
}

function emptyState(title, text) {
  return `<div class="empty"><h2>${esc(title)}</h2><p>${esc(text)}</p></div>`;
}

// ---------- feed (MLS-05 O1) ----------

function renderFeed() {
  const filters = { minSeverity: "low", type: "", symbol: "" };
  view.innerHTML = `
    <section class="page feed" aria-labelledby="feed-title">
      <div class="hero">
        <div class="hero-text">
          <h1 id="feed-title">Alert feed</h1>
          <p class="lede">Real-time anomaly alerts from the detection rules. Each row opens the case for that trading pair.</p>
        </div>
        <div class="kpis">
          <div class="kpi"><span class="kpi-value" data-kpi="alertsLastHour">0</span><span class="kpi-label">alerts in 60 min</span></div>
          <div class="kpi kpi-critical"><span class="kpi-value" data-kpi="criticalLastHour">0</span><span class="kpi-label">critical</span></div>
          <div class="kpi"><span class="kpi-value" data-kpi="symbolsLastHour">0</span><span class="kpi-label">anomalous pairs</span></div>
          <div class="kpi"><span class="kpi-value" data-kpi="casesTouched">0</span><span class="kpi-label">cases</span></div>
        </div>
      </div>

      <figure class="strip-wrap">
        <svg id="strip" class="strip" viewBox="0 0 600 84" preserveAspectRatio="none" role="img" aria-label="Alerts in the last 60 minutes"></svg>
        <figcaption class="strip-axis"><span>60 min ago</span><span>30 min</span><span class="now">now</span></figcaption>
      </figure>

      <div class="toolbar">
        <div class="chips" role="radiogroup" aria-label="Minimum severity">
          ${[["low", "All"], ["medium", "Medium and up"], ["high", "High and up"], ["critical", "Critical"]]
            .map(([v, t], i) => `<button type="button" role="radio" class="chip sev-${v}" data-sev="${v}" aria-checked="${i === 0}">${t}</button>`)
            .join("")}
        </div>
        <label class="field">Type
          <select id="f-type">
            <option value="">All</option>
            ${Object.entries(L.ALERT_TYPE_LABEL).map(([v, t]) => `<option value="${v}">${esc(t)}</option>`).join("")}
          </select>
        </label>
        <label class="field">Pair
          <input id="f-symbol" type="search" placeholder="ABC-USDT" autocomplete="off" spellcheck="false">
        </label>
        <span class="count" id="f-count" aria-live="polite"></span>
      </div>

      <ol class="ledger" id="ledger"></ol>
      <div class="feed-foot">
        <p class="empty-note" id="feed-empty" hidden></p>
        <button type="button" class="more" id="more" hidden>Load more</button>
      </div>
    </section>`;

  const ledger = document.getElementById("ledger");
  const countEl = document.getElementById("f-count");
  const emptyEl = document.getElementById("feed-empty");
  const moreBtn = document.getElementById("more");

  const visible = () => store.alerts.filter((a) => L.matchesFilter(a, filters));

  function paintKpis() {
    const s = L.feedSummary(store.alerts, Date.now() * 1000);
    for (const [k, v] of Object.entries(s)) {
      const el = view.querySelector(`[data-kpi="${k}"]`);
      if (el) animateNumber(el, v);
    }
  }

  function paintStrip() {
    const svg = document.getElementById("strip");
    if (!svg) return;
    const now = Date.now() * 1000;
    const W = 600;
    const H = 84;
    const win = 60 * L.MINUTE_US;
    const parts = [];
    for (let m = 15; m < 60; m += 15) {
      const x = (m / 60) * W;
      parts.push(`<line class="grid" x1="${x}" x2="${x}" y1="0" y2="${H}"/>`);
    }
    let i = 0;
    for (const a of [...store.alerts].reverse()) {
      const x = L.timelineX(a.window_start_ts_us, now, win, W);
      if (x === null) continue;
      const h = 14 + a.risk_score * 62;
      const delay = Math.min(i * 18, 600);
      i++;
      parts.push(
        `<rect class="tick sev-${a.severity}" x="${(x - 1.5).toFixed(1)}" y="${(H - h).toFixed(1)}" width="3" height="${h.toFixed(1)}" style="--d:${delay}ms"><title>${esc(a.symbol)} · ${esc(L.fmtClock(a.detected_at_ts_us))} · ${L.fmtScore(a.risk_score)}</title></rect>`,
      );
    }
    parts.push(`<line class="now-line" x1="${W - 1}" x2="${W - 1}" y1="0" y2="${H}"/>`);
    svg.innerHTML = parts.join("");
  }

  function paintLedger(fresh = new Set()) {
    const matches = visible();
    const rows = L.groupFeedAlerts(matches);
    ledger.innerHTML = rows.slice(0, LEDGER_SHOW)
      .map(({ alert, count }) => entryHTML(alert, fresh.has(alert.alert_id), count)).join("");
    countEl.textContent = `${matches.length} matching alerts · ${rows.length} rows`;
    const noneAtAll = store.alerts.length === 0;
    emptyEl.hidden = rows.length > 0;
    if (noneAtAll) {
      emptyEl.innerHTML = DEMO
        ? "No alerts yet."
        : "No alerts in MongoDB yet. Alerts appear while the detector and sink are running. Add <code>?demo=1</code> to the URL to see sample data.";
    } else {
      emptyEl.textContent = "No alerts match the filters.";
    }
    moreBtn.hidden = !store.nextCursor;
  }

  // filters
  view.querySelectorAll(".chip").forEach((chip) => {
    chip.addEventListener("click", () => {
      filters.minSeverity = chip.dataset.sev;
      view.querySelectorAll(".chip").forEach((c) => c.setAttribute("aria-checked", String(c === chip)));
      paintLedger();
    });
  });
  document.getElementById("f-type").addEventListener("change", (e) => {
    filters.type = e.target.value;
    paintLedger();
  });
  document.getElementById("f-symbol").addEventListener("input", (e) => {
    filters.symbol = e.target.value;
    paintLedger();
  });

  moreBtn.addEventListener("click", async () => {
    if (!store.nextCursor) return;
    moreBtn.disabled = true;
    try {
      const page = await getJSON(`/alerts?limit=100&cursor=${encodeURIComponent(store.nextCursor)}`);
      store.alerts = L.mergeAlerts(store.alerts, page.items, FEED_KEEP * 2);
      store.nextCursor = page.next_cursor;
      paintLedger();
    } catch (err) {
      notice("Could not load more", errorText(err), "high");
    } finally {
      moreBtn.disabled = false;
    }
  });

  // live updates for this page
  const unsubscribe = onLiveAlert((alert) => {
    paintKpis();
    paintStrip();
    if (visible().some((a) => a.alert_id === alert.alert_id)) {
      paintLedger(new Set([alert.alert_id]));
      window.setTimeout(() => {
        ledger.querySelectorAll(".is-new").forEach((el) => el.classList.remove("is-new"));
      }, 1400);
    }
  });
  const clock = window.setInterval(paintStrip, 5000);

  paintKpis();
  paintStrip();
  paintLedger();
  return () => {
    unsubscribe();
    window.clearInterval(clock);
  };
}

// ---------- cases list (MLS-05 route /cases) ----------

async function renderCases() {
  view.innerHTML = `
    <section class="page" aria-labelledby="cases-title">
      <div class="page-head">
        <div>
          <h1 id="cases-title">Cases</h1>
          <p class="lede">Clusters of alerts on the same trading pair, merged when less than 30 minutes apart.</p>
        </div>
        <label class="field">Status
          <select id="c-status">
            <option value="">All</option>
            <option value="open">Open</option>
            <option value="closed">Closed</option>
          </select>
        </label>
      </div>
      <div id="case-list" class="case-list" aria-busy="true"><p class="loading">Loading…</p></div>
    </section>`;
  const list = document.getElementById("case-list");
  const sel = document.getElementById("c-status");

  async function load() {
    list.setAttribute("aria-busy", "true");
    try {
      const qs = sel.value ? `?status=${encodeURIComponent(sel.value)}` : "";
      const page = await getJSON(`/cases${qs}`);
      if (!page.items.length) {
        list.innerHTML = emptyState("No cases yet", "A case is created with the first alert on a trading pair.");
        return;
      }
      const now = Date.now() * 1000;
      list.innerHTML = `
        <div class="case-row case-row-head" aria-hidden="true">
          <span>Pair</span><span>Max risk</span><span>Alerts</span><span>Latest</span>
        </div>
        ${page.items
          .map(
            (c, i) => `
          <a class="case-row" href="#/cases/${encodeURIComponent(c.case_id)}" style="--i:${i}">
            <span class="case-name">
              <strong>${esc(c.symbol)}</strong>
              <span class="venue">${esc(c.exchange)} · <span class="status ${c.status === "open" ? "is-open" : ""}">${c.status === "open" ? "open" : "closed"}</span></span>
            </span>
            <span class="bar sev-${L.severityFromScore(c.max_risk)}"><span class="bar-fill" data-width="${Math.round(c.max_risk * 100)}"></span><span class="bar-label">${L.fmtScore(c.max_risk)}</span></span>
            <span class="count-cell">${c.alert_count}</span>
            <span class="ago">${esc(L.fmtAgo(c.last_alert_ts_us, now))}</span>
          </a>`,
          )
          .join("")}`;
      animateRings(list);
    } catch (err) {
      list.innerHTML = emptyState("Could not load cases", errorText(err));
    } finally {
      list.setAttribute("aria-busy", "false");
    }
  }

  sel.addEventListener("change", load);
  await load();
}

// ---------- case page (MLS-05 O2) ----------

async function renderCase(caseId) {
  view.innerHTML = `<section class="page" aria-busy="true"><p class="loading">Loading case…</p></section>`;
  let data;
  try {
    data = await getJSON(`/cases/${encodeURIComponent(caseId)}`);
  } catch (err) {
    view.innerHTML = `<section class="page">${backLink()}${emptyState(
      err.status === 404 ? "Case not found" : "Could not load case",
      errorText(err),
    )}</section>`;
    return () => {};
  }
  const { case: c, alerts, features, context } = data;
  const reasons = L.groupReasons(alerts);
  const span = c.last_alert_ts_us - c.first_alert_ts_us;

  view.innerHTML = `
    <section class="page case" aria-labelledby="case-title">
      ${backLink()}
      <header class="case-head">
        <div>
          <p class="eyebrow-line"><span class="venue">${esc(c.exchange)}</span> · ${c.status === "open" ? "open" : "closed"}</p>
          <h1 id="case-title">${esc(c.symbol)}</h1>
          <p class="lede">From ${esc(L.fmtDateTime(c.first_alert_ts_us))} to ${esc(L.fmtDateTime(c.last_alert_ts_us))}${span > 0 ? ` · lasting ${Math.round(span / L.MINUTE_US)} min` : ""}</p>
          <dl class="case-stats">
            <div><dt>Alerts</dt><dd>${c.alert_count}</dd></div>
            <div><dt>Types</dt><dd>${c.alert_types.map((t) => esc(L.alertTypeLabel(t))).join(", ") || "—"}</dd></div>
            <div><dt>Max risk</dt><dd>${L.fmtScore(c.max_risk)}</dd></div>
          </dl>
        </div>
        ${ringHTML(c.max_risk, 132)}
      </header>

      <figure class="chart-card">
        <figcaption>Per-minute close price and volume, from 30 minutes before to 30 minutes after the alerts</figcaption>
        <div class="chart-wrap" id="chart-wrap">
          ${features.length ? "" : emptyState("No candle data yet", "No feature rows for this range. Check the sink (MLS-04) and the detector.")}
        </div>
        <p class="chart-hint" id="chart-hint" aria-live="off"></p>
      </figure>

      <div class="case-cols">
        <section class="panel" aria-labelledby="reasons-title">
          <h2 id="reasons-title">Reasons</h2>
          ${reasons.length ? `
          <table class="reason-table">
            <thead><tr><th>Code</th><th>Count</th><th>Max value</th><th>Threshold</th></tr></thead>
            <tbody>${reasons
              .map(
                (r) => `<tr><td>${esc(L.reasonLabel(r.code))}<span class="code">${esc(r.code)}</span></td><td>${r.count}</td><td>${r.value === null ? "—" : r.value.toFixed(2)}</td><td>${r.threshold ?? "—"}</td></tr>`,
              )
              .join("")}</tbody>
          </table>` : `<p class="muted">No reasons were recorded in the alerts.</p>`}
        </section>
        <section class="panel" aria-labelledby="alerts-title">
          <h2 id="alerts-title">Related alerts</h2>
          <ol class="case-alerts">
            ${alerts
              .map(
                (a) => `<li class="sev-${esc(a.severity)}"><span class="sev-rule" aria-hidden="true"></span>
                  <time>${esc(L.fmtClock(a.window_start_ts_us))}</time>
                  <span>${esc(L.alertTypeLabel(a.alert_type))}</span>
                  <span class="entry-risk">${L.fmtScore(a.risk_score)}</span></li>`,
              )
              .join("")}
          </ol>
        </section>
      </div>
    </section>`;

  animateRings();
  if (features.length) drawChart(features, context, alerts);
  return () => {};
}

function drawChart(features, context, alerts) {
  const wrap = document.getElementById("chart-wrap");
  const hint = document.getElementById("chart-hint");
  const W = 960;
  const H = 340;
  const g = L.buildChart(features, { width: W, height: H, x0: context.from_ts_us, x1: context.to_ts_us });
  const maxRisk = Math.max(0, ...alerts.map((a) => a.risk_score));
  const markers = alerts
    .map((a) => {
      const x = g.x(a.window_start_ts_us + L.MINUTE_US / 2);
      const pulse = a.risk_score === maxRisk ? " is-peak" : "";
      return `<g class="marker sev-${esc(a.severity)}${pulse}">
        <line x1="${x.toFixed(1)}" x2="${x.toFixed(1)}" y1="${g.plot.top}" y2="${g.plot.priceBottom}"/>
        <circle cx="${x.toFixed(1)}" cy="${g.plot.top + 6}" r="4.5"/></g>`;
    })
    .join("");
  const bars = g.bars
    .map((b) => `<rect class="vol ${b.buy ? "is-buy" : ""}" x="${b.x.toFixed(1)}" y="${b.y.toFixed(1)}" width="${b.w.toFixed(1)}" height="${b.h.toFixed(1)}"/>`)
    .join("");
  const ticks = [0, 0.25, 0.5, 0.75, 1]
    .map((f) => {
      const t = context.from_ts_us + f * (context.to_ts_us - context.from_ts_us);
      const x = g.x(t);
      return `<text x="${x.toFixed(1)}" y="${H - 6}" text-anchor="${f === 0 ? "start" : f === 1 ? "end" : "middle"}">${esc(L.fmtClock(t).slice(0, 5))}</text>`;
    })
    .join("");
  const yTicks = [g.yRange.min, (g.yRange.min + g.yRange.max) / 2, g.yRange.max]
    .map((v) => `<text x="${g.plot.left - 8}" y="${g.y(v).toFixed(1)}" text-anchor="end" dominant-baseline="middle">${Number(v).toPrecision(4)}</text>`)
    .join("");

  wrap.innerHTML = `
    <svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="Price and volume chart">
      <defs>
        <linearGradient id="area-fill" x1="0" x2="0" y1="0" y2="1">
          <stop offset="0" stop-color="var(--live)" stop-opacity="0.26"/>
          <stop offset="1" stop-color="var(--live)" stop-opacity="0"/>
        </linearGradient>
      </defs>
      <g class="axis">${yTicks}${ticks}</g>
      <path class="area" d="${g.area}" fill="url(#area-fill)"/>
      <g class="volumes">${bars}</g>
      <path class="price draw" d="${g.line}" pathLength="1"/>
      <g class="markers">${markers}</g>
      <g class="cursor" hidden>
        <line class="cursor-line" y1="${g.plot.top}" y2="${g.plot.priceBottom}"/>
        <circle class="cursor-dot" r="4"/>
      </g>
    </svg>`;

  const svg = wrap.querySelector("svg");
  const cursor = svg.querySelector(".cursor");
  const cLine = cursor.querySelector(".cursor-line");
  const cDot = cursor.querySelector(".cursor-dot");
  const domainLo = context.from_ts_us;
  const domainHi = context.to_ts_us;
  svg.addEventListener("pointermove", (e) => {
    const rect = svg.getBoundingClientRect();
    const xs = ((e.clientX - rect.left) / rect.width) * W;
    if (xs < g.plot.left || xs > g.plot.right) {
      cursor.hidden = true;
      hint.textContent = "";
      return;
    }
    const t = domainLo + ((xs - g.plot.left) / (g.plot.right - g.plot.left)) * (domainHi - domainLo);
    const p = L.nearestPoint(g.points, t);
    if (!p) return;
    cursor.hidden = false;
    cLine.setAttribute("x1", p.x.toFixed(1));
    cLine.setAttribute("x2", p.x.toFixed(1));
    cDot.setAttribute("cx", p.x.toFixed(1));
    cDot.setAttribute("cy", p.y.toFixed(1));
    const feature = features.find((f) => f.window_start_ts_us === p.t);
    hint.textContent = feature
      ? `${L.fmtClock(p.t)} · close ${Number(feature.close).toPrecision(5)} · volume ${L.fmtUsd(feature.volume_usd)} · change ${L.fmtPct(feature.price_change_pct)}`
      : "";
  });
  svg.addEventListener("pointerleave", () => {
    cursor.hidden = true;
    hint.textContent = "";
  });
}

// ---------- wallet page (MLS-07, O3) ----------

async function showFullPath(w) {
  let graph;
  try {
    graph = await getJSON(`/wallets/${encodeURIComponent(w.address)}/graph`);
  } catch {
    return; // keep the summary (e.g. demo mode or edges not exported)
  }
  const box = view.querySelector(".path-panel .path");
  // the user may have moved to another wallet while this was loading
  if (!graph.path || !box || view.querySelector(".address")?.textContent !== w.address) return;
  box.innerHTML = graph.path.slice().reverse().map((a, i, all) => {
    const bad = i === all.length - 1;
    const label = i === 0 ? "This wallet" : bad ? esc(L.sourceLabel(w.nearest_bad_source) || "flagged wallet") : "Intermediary";
    const node = `<a class="node ${bad ? "node-bad" : ""}" href="#/wallets/${encodeURIComponent(a)}"><span class="node-label">${label}</span><span class="node-addr">${esc(L.shortAddress(a))}</span></a>`;
    return i === 0 ? node : `<div class="edge" style="--hops:1"><span class="hops">← funds</span></div>${node}`;
  }).join("");
  view.querySelector("#path-note")?.remove();
}

async function renderWallet(address) {
  walletInput.value = address;
  view.innerHTML = `<section class="page" aria-busy="true"><p class="loading">Looking up wallet…</p></section>`;
  let w;
  try {
    w = await getJSON(`/wallets/${encodeURIComponent(address)}/risk`);
  } catch (err) {
    const notFound = err.status === 404;
    view.innerHTML = `
      <section class="page wallet">
        ${backLink("#/feed", "← Alert feed")}
        <h1>Wallet</h1>
        <p class="address">${esc(address)}</p>
        ${notFound
          ? `<div class="notice"><strong>No risk data for this address yet.</strong>
             <p>This does <em>not</em> mean the wallet is clean. The address is not in the batch export yet (OFAC labels, darklist, fund-flow graph).</p></div>`
          : `<div class="notice is-error">${esc(errorText(err))}</div>`}
      </section>`;
    return () => {};
  }

  const hasPath = w.hops_to_nearest_bad !== null && w.nearest_bad_address;
  const labels = (w.label_sources ?? []).map((s) => `<span class="badge">${esc(L.sourceLabel(s))}</span>`).join("");

  view.innerHTML = `
    <section class="page wallet" aria-labelledby="wallet-title">
      ${backLink("#/feed", "← Alert feed")}
      <header class="wallet-head">
        <div>
          <p class="eyebrow-line">Ethereum wallet · data as of ${esc(w.as_of_date)}</p>
          <h1 id="wallet-title">Wallet risk score</h1>
          <p class="address">${esc(w.address)}</p>
          ${w.is_exchange_wallet ? `<p class="notice-inline">Exchange wallet. Risk does not propagate through this wallet (rule BAT-09).</p>` : ""}
        </div>
        ${ringHTML(w.risk_score, 132)}
      </header>

      <div class="wallet-grid">
        <section class="panel path-panel" aria-labelledby="path-title">
          <h2 id="path-title">Path to the nearest flagged wallet</h2>
          ${hasPath ? `
          <div class="path">
            <a class="node node-self" href="#/wallets/${encodeURIComponent(w.address)}"><span class="node-label">This wallet</span><span class="node-addr">${esc(L.shortAddress(w.address))}</span></a>
            <div class="edge" style="--hops:${w.hops_to_nearest_bad}"><span class="hops">${w.hops_to_nearest_bad} hops</span></div>
            <a class="node node-bad" href="#/wallets/${encodeURIComponent(w.nearest_bad_address)}"><span class="node-label">${esc(L.sourceLabel(w.nearest_bad_source) || "flagged wallet")}</span><span class="node-addr">${esc(L.shortAddress(w.nearest_bad_address))}</span></a>
          </div>
          <p class="muted" id="path-note">The hop-by-hop path is not available yet (graph edges must be exported). Only the hop count and nearest wallet are shown.</p>`
          : `<p class="muted">No flagged wallet on any known path.</p>`}
        </section>

        <section class="panel" aria-labelledby="taint-title">
          <h2 id="taint-title">Taint</h2>
          <div class="taint">
            <div class="bar sev-${L.severityFromScore(w.taint_score)}"><span class="bar-fill" data-width="${Math.round(w.taint_score * 100)}"></span></div>
            <p class="taint-value">${L.fmtScore(w.taint_score)} <span class="muted">on a 0 to 1 scale, propagated with decay per hop</span></p>
          </div>
          <h3>Label sources</h3>
          ${labels ? `<div class="badges">${labels}</div>` : `<p class="muted">No direct labels for this address.</p>`}
        </section>

        <section class="panel" aria-labelledby="flows-title">
          <h2 id="flows-title">Fund flows</h2>
          <dl class="facts">
            <div><dt>Total in</dt><dd>${L.fmtUsd(w.total_in_usd)}</dd></div>
            <div><dt>Total out</dt><dd>${L.fmtUsd(w.total_out_usd)}</dd></div>
            <div><dt>Fan-in</dt><dd>${w.fan_in ?? "—"}</dd></div>
            <div><dt>Fan-out</dt><dd>${w.fan_out ?? "—"}</dd></div>
            <div><dt>PageRank</dt><dd>${w.pagerank === null || w.pagerank === undefined ? "—" : Number(w.pagerank).toExponential(2)}</dd></div>
            <div><dt>First seen</dt><dd>${w.first_seen_ts_us ? esc(L.fmtDateTime(w.first_seen_ts_us)) : "—"}</dd></div>
            <div><dt>Last seen</dt><dd>${w.last_seen_ts_us ? esc(L.fmtDateTime(w.last_seen_ts_us)) : "—"}</dd></div>
          </dl>
        </section>
      </div>
      <p class="footnote">Scores are computed in batch (R4) and exported to MongoDB. They are investigation signals only, not a legal finding about the wallet.</p>
    </section>`;
  if (hasPath && w.hops_to_nearest_bad > 0) showFullPath(w);

  animateRings();
  return () => {};
}

// ---------- helpers for pages ----------

function backLink(href = "#/feed", text = "← Alert feed") {
  return `<a class="back" href="${href}">${esc(text)}</a>`;
}

function errorText(err) {
  if (err instanceof ApiError) return err.status === 0 ? "Cannot connect to the API." : `Error ${err.status}: ${err.message}`;
  return err?.message ?? "Unknown error.";
}

// ---------- router ----------

const ROUTES = [
  { re: /^\/model\/?$/, nav: "model", run: () => renderModel({ view, getJSON, emptyState }) },
  { re: /^\/market\/?$/, nav: "market", run: () => renderMarket({ view, getJSON, emptyState }) },
  { re: /^\/quality\/?$/, nav: "quality", run: () => renderQuality({ view, getJSON, emptyState }) },
  { re: /^\/(feed)?$/, nav: "feed", run: () => renderFeed() },
  { re: /^\/overview\/?$/, nav: "overview", run: () => renderOverview({ view, getJSON, emptyState }) },
  { re: /^\/cases\/?$/, nav: "cases", run: () => renderCases() },
  { re: /^\/cases\/(.+)$/, nav: "cases", run: (m) => renderCase(decodeURIComponent(m[1])) },
  { re: /^\/wallets\/(.+)$/, nav: "wallet", run: (m) => renderWallet(decodeURIComponent(m[1]).toLowerCase()) },
];

let cleanup = () => {};
let routeToken = 0;

async function route() {
  const token = ++routeToken;
  const path = (location.hash.replace(/^#/, "") || "/feed").split("?")[0];
  const hit = ROUTES.map((r) => ({ r, m: path.match(r.re) })).find((x) => x.m);
  cleanup();
  cleanup = () => {};
  document.querySelectorAll("[data-nav]").forEach((a) => {
    a.classList.toggle("is-active", hit?.r.nav === a.dataset.nav);
  });
  if (!hit) {
    view.innerHTML = `<section class="page">${emptyState("Page not found", "Choose Alert feed or Cases in the top bar.")}</section>`;
    return;
  }
  view.classList.remove("view-enter");
  void view.offsetWidth; // restart the page-enter transition
  view.classList.add("view-enter");
  const done = await hit.r.run(hit.m);
  if (token !== routeToken) {
    // the user navigated again while this page was loading: drop its work
    if (typeof done === "function") done();
    return;
  }
  cleanup = typeof done === "function" ? done : () => {};
}

walletForm.addEventListener("submit", (e) => {
  e.preventDefault();
  const raw = walletInput.value.trim().toLowerCase();
  if (!raw) return;
  location.hash = `#/wallets/${encodeURIComponent(raw)}`;
});

window.addEventListener("hashchange", route);
bootstrap();
