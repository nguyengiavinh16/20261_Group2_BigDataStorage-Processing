// MLS-08 training artifacts and precomputed replay scores. All plots use saved data.
import * as C from "./charts.js";
import { esc, fmtClock } from "./lib.js";

const pct = (v) => v == null ? "—" : `${(v * 100).toFixed(1)}%`;
const num = (v) => v == null ? "—" : Number(v).toFixed(2);
const none = '<p class="muted">No data for this chart yet.</p>';
const panel = (title, body, note = "", wide = false) => `<section class="panel ov-panel ${wide ? "span-2" : ""}"><h2>${esc(title)}</h2><p class="ov-note">${esc(note)}</p>${body}</section>`;
const metricName = (name) => ({xgboost: "XGBoost", isolation_forest: "IsolationForest"})[name] ?? name;

/** Numeric series with signed scales; missing values break paths instead of becoming zero. */
export function seriesChart(series, { label, from, to, min = null, max = null, refs = [] }) {
  const values = series.flatMap(s => s.points.map(p => p.v)).filter(Number.isFinite).concat(refs);
  if (!values.length) return none;
  const lo = min ?? Math.min(...values);
  const hi = max ?? Math.max(...values);
  const span = hi - lo || 1;
  const bottom = min == null ? lo - span * .08 : lo;
  const top = max == null ? hi + span * .08 : hi;
  const x = t => 55 + (t - from) / (to - from || 1) * 640;
  const y = v => 195 - (v - bottom) / (top - bottom || 1) * 175;
  const grid = Array.from({length: 5}, (_, i) => {
    const v = bottom + (top - bottom) * i / 4;
    return `<line class="grid" x1="55" x2="695" y1="${y(v)}" y2="${y(v)}"/><text class="ax" x="48" y="${y(v)}" text-anchor="end">${num(v)}</text>`;
  }).join("");
  const paths = series.map((s, i) => {
    let pen = false;
    const d = s.points.map(p => {
      if (!Number.isFinite(p.v)) { pen = false; return ""; }
      const command = `${pen ? "L" : "M"}${x(p.t)},${y(p.v)}`;
      pen = true;
      return command;
    }).join("");
    return `<g class="ml-series ml-series-${i}"><path d="${d}"/>${s.points.filter(p => Number.isFinite(p.v)).map(p => `<circle cx="${x(p.t)}" cy="${y(p.v)}" r="2"><title>${esc(s.label)} · ${esc(fmtClock(p.t))}: ${num(p.v)}</title></circle>`).join("")}</g>`;
  }).join("");
  const ticks = [0, .25, .5, .75, 1].map(f => `<text class="ax" x="${55 + f * 640}" y="222" text-anchor="${f === 0 ? "start" : f === 1 ? "end" : "middle"}">${esc(fmtClock(from + f * (to - from)))}</text>`).join("");
  return `<div class="legend">${series.map((s, i) => `<span class="ml-legend ml-color-${i}">● ${esc(s.label)}</span>`).join("")}</div><svg class="ov-svg" viewBox="0 0 720 235" role="img" aria-label="${esc(label)}">${grid}${refs.map(v => `<line class="ref" x1="55" x2="695" y1="${y(v)}" y2="${y(v)}"><title>Threshold ${num(v)}</title></line>`).join("")}${paths}${ticks}</svg>`;
}

export function probabilityBins(scores) {
  const counts = Array(10).fill(0);
  for (const s of scores) {
    if (Number.isFinite(s.xgboost_score) && s.xgboost_score >= 0 && s.xgboost_score <= 1)
      counts[Math.min(9, Math.floor(s.xgboost_score * 10))]++;
  }
  return counts.map((value, i) => ({label: `${(i / 10).toFixed(1)}–${((i + 1) / 10).toFixed(1)}`, value}));
}

/** Mean saved score per observed UTC day/hour; absent hours stay explicitly empty. */
export function scoreHeatmap(scores) {
  const days = [...new Set(scores.map(s => new Date(s.window_start_ts_us / 1000).toISOString().slice(0, 10)))].sort();
  const cells = new Map();
  for (const s of scores) {
    const date = new Date(s.window_start_ts_us / 1000);
    const key = `${date.toISOString().slice(0, 10)}:${date.getUTCHours()}`;
    const values = cells.get(key) ?? [];
    values.push(s.xgboost_score);
    cells.set(key, values);
  }
  return `<div class="ml-heatmap" role="table" aria-label="Mean XGBoost score by UTC hour"><div class="ml-heat-row" role="row"><span>UTC date</span>${Array.from({length:24}, (_,h) => `<span>${String(h).padStart(2,"0")}</span>`).join("")}</div>${days.map(day => `<div class="ml-heat-row" role="row"><span>${esc(day)}</span>${Array.from({length:24}, (_,h) => {
    const values = cells.get(`${day}:${h}`);
    const mean = values ? values.reduce((a,b) => a+b,0) / values.length : null;
    return `<span role="cell" class="ml-heat-cell ${mean == null ? "is-missing" : ""}" style="--intensity:${mean ?? 0}" title="${esc(day)} ${h}:00 UTC · ${mean == null ? "No data" : `${num(mean)} · ${values.length} window${values.length === 1 ? "" : "s"}`}">${mean == null ? "—" : num(mean)}</span>`;
  }).join("")}</div>`).join("")}</div>`;
}

export function trainingPanels(data) {
  const results = Object.entries(data.training_metrics ?? {});
  const metrics = ["recall", "precision", "precision_at_10", "pr_auc"];
  const metricLabel = {recall: "Recall", precision: "Precision", precision_at_10: "Precision@10", pr_auc: "PR-AUC"};
  const comparison = results.map(([name, r]) => `<div class="ml-metric-group"><h3>${esc(metricName(name))}</h3>${metrics.map(k => `<div class="ml-metric"><span>${metricLabel[k]}</span><progress max="1" value="${Number.isFinite(r[k]) ? r[k] : 0}" aria-label="${esc(name)} ${metricLabel[k]}"></progress><b>${pct(r[k])}</b></div>`).join("")}</div>`).join("");
  const bars = key => C.hbars(results.filter(([, r]) => Number.isFinite(r[key])).map(([name, r]) => ({label: metricName(name), value: Number(r[key].toFixed(3))}))) || none;
  const importance = Object.entries(data.feature_importance ?? {}).sort((a, b) => b[1] - a[1]).map(([label, v]) => ({label, value: Number(v.toFixed(3))}));
  return panel("Rules and models · evaluation metrics", comparison, "Metrics are taken as-is from training_report.json. PR-AUC is per window; recall and precision are per event. Missing metrics show as —.", true)
    + panel("Feature contribution · SHAP", C.hbars(importance) || none, "XGBoost mean |SHAP|; shows contribution magnitude, not direction of effect.")
    + panel("False alerts / day", bars("false_alerts_per_day"), "Using the evaluation scope from the training report.")
    + panel("Median detection delay · seconds", bars("median_delay_s"), "A model that detects no events has no delay value.")
    + panel("Rows per training split", C.hbars(Object.entries(data.splits ?? {}).map(([label, s]) => ({label, value: s.rows}))) || none, "In single-day mode, supervised_fit contains the diagnostic; these splits are not independent and must not be summed.")
    + panel("Scope and provenance", `<dl class="ml-provenance"><dt>Registered model</dt><dd>${esc(data.model_version)}</dd><dt>MLflow training run</dt><dd>${esc(data.training_run_id)}</dd><dt>Training data run</dt><dd>${esc(data.training_source_run_id ?? "—")}</dd><dt>Replay being viewed</dt><dd>${esc(data.replay_run_id)}</dd><dt>Evaluation method</dt><dd>${esc(data.evaluation_mode)}</dd><dt>Match window</dt><dd>−${esc(data.evaluation_params?.before_minutes ?? "—")} / +${esc(data.evaluation_params?.after_minutes ?? "—")} min · event time</dd></dl><table class="ov-table"><thead><tr><th>Model / rule</th><th>Evaluation scope</th><th>Events</th></tr></thead><tbody>${results.map(([name, r]) => `<tr><td>${esc(metricName(name))}</td><td>${esc(r.evaluation_scope ?? data.evaluation_mode)}</td><td>${esc(r.n_events ?? "—")}</td></tr>`).join("")}</tbody></table>`, "Training metrics and replay scores are shown separately to avoid mixing scopes.", true);
}

export function scorePanels(scores, features, summary) {
  if (!scores.length) return none;
  const from = scores[0].window_start_ts_us;
  const to = Math.max(from + 60e6, scores.at(-1).window_end_ts_us);
  const timeline = (field, label, refs, bounds = {}) => seriesChart([{label, points: scores.map(s => ({t: s.window_start_ts_us, v: s[field]}))}], {label, from, to, refs, ...bounds});
  const flags = scores.filter(s => s.xgboost_high).map(s => ({window_start_ts_us: s.window_start_ts_us, severity: "high", risk_score: s.xgboost_score, alert_type: "MODEL_SCORE_HIGH"}));
  const agreement = [
    {label: "Both above threshold", value: scores.filter(s => s.xgboost_high && s.isolation_forest_high).length},
    {label: "XGBoost only", value: scores.filter(s => s.xgboost_high && !s.isolation_forest_high).length},
    {label: "IsolationForest only", value: scores.filter(s => !s.xgboost_high && s.isolation_forest_high).length},
    {label: "Both below threshold", value: scores.filter(s => !s.xgboost_high && !s.isolation_forest_high).length},
  ];
  return panel("Price, USD volume and z-score", features.length ? C.priceChart(features, flags, {W: 1100, H: 330, x0: from, x1: to}).svg : none, "Close price from saved features; vertical marks show windows where XGBoost is above threshold.", true)
    + panel("XGBoost score over time", timeline("xgboost_score", "XGBoost", [summary.xgboost_threshold], {min: 0, max: 1}), `Threshold ${num(summary.xgboost_threshold)} · model-estimated probability, not calibrated.`)
    + panel("IsolationForest anomaly score", timeline("isolation_forest_score", "IsolationForest", [summary.isolation_forest_threshold]), `Threshold ${num(summary.isolation_forest_threshold)} · raw anomaly score, not a probability.`)
    + panel("XGBoost score distribution", C.hbars(probabilityBins(scores)), "Window count per score bin for the selected symbol and time range.")
    + panel("Agreement between the two models", C.hbars(agreement), "Counts saved above-threshold windows per model; no ground-truth labels are used.")
    + panel("Model score heatmap by UTC hour", scoreHeatmap(scores), "Mean XGBoost score per hour; a — cell is an hour with no data, not a score of 0.", true)
    + panel("Trading volume (USD)", features.length ? seriesChart([{label: "Volume USD", points: features.map(f => ({t: f.window_start_ts_us, v: f.volume_usd}))}], {label: "USD volume from Gold", from, to, min: 0}) : none, "volume_usd comes straight from Gold; the API does not recompute features.")
    + panel("Taker buy ratio", features.length ? seriesChart([{label: "Taker buy ratio", points: features.map(f => ({t: f.window_start_ts_us, v: f.taker_buy_ratio}))}], {label: "Taker buy ratio", from, to, min: 0, max: 1}) : none, "Share of taker-initiated buy volume; unknown values are left blank.");
}

export async function renderModel({view, getJSON, emptyState}) {
  view.innerHTML = '<section class="page ov ml-page"><h1>ML model · MLS-08</h1><p>Reading training results…</p></section>';
  const root = view.firstElementChild;
  let alive = true;
  let generation = 0;
  let summary;
  try {
    summary = await getJSON("/model/summary");
    if (!root.isConnected) return;
    if (summary.status !== "ready") {
      root.innerHTML = `<h1>ML model · MLS-08</h1>${emptyState("No model results yet", summary.message ?? "Select a replay that has the MLS-08 model loaded. The live stream has no model scores yet.")}`;
      return;
    }
    const demo = summary.evaluation_mode === "single_day_demo";
    root.innerHTML = `<div class="page-head"><div><p class="eyebrow">CryptoGuard · Training → model → dashboard</p><h1>Model and anomaly detection</h1><p class="muted">${esc(summary.model_version)} · ${esc(summary.event_date_utc ?? "By event / time")} · ${esc(summary.exchange)}</p></div><a class="more" href="#/cases">Open investigation cases ↗</a></div>
      ${demo || !summary.conclusive ? `<aside class="ml-warning" role="note"><strong>${demo ? "Single-day demo · XGBoost saw this event during training." : "Not enough events to judge model quality."}</strong><p>${demo ? "XGBoost metrics are in-sample; there is no independent event test set yet. Do not use these results to claim generalisation." : "See the scope and event count for each model below."}</p></aside>` : ""}
      <div class="ov-kpis">${[["Registered model", summary.model_version], ["Scored windows", summary.scored_windows], ["XGBoost above threshold", summary.xgboost_alerts], ["IsolationForest above threshold", summary.isolation_forest_high_windows]].map(([label, value]) => `<div class="ov-kpi"><div class="ov-kpi-label">${esc(label)}</div><div class="ov-kpi-value ml-kpi-value">${esc(value)}</div><div class="ov-kpi-sub">Whole scored replay</div></div>`).join("")}</div>
      <div class="panel ml-filters"><label>Symbol <select id="ml-symbol">${summary.symbols.map(s => `<option>${esc(s)}</option>`).join("")}</select></label><label>Time range <select id="ml-range"><option value="0">All loaded data</option><option value="1">Last 1 hour</option><option value="6">Last 6 hours</option><option value="24">Last 24 hours</option></select></label><button type="button" class="more" id="ml-refresh">Refresh</button><span class="muted" id="ml-coverage"></span></div>
      <div class="ov-grid" id="ml-scores"></div><div class="ov-grid ml-training">${trainingPanels(summary)}</div>`;
    async function loadScores() {
      const token = ++generation;
      const symbol = root.querySelector("#ml-symbol").value;
      const exchange = summary.exchange;
      const box = root.querySelector("#ml-scores");
      box.innerHTML = '<p class="muted">Loading model scores…</p>';
      try {
        const data = await getJSON(`/model/scores?symbol=${encodeURIComponent(symbol)}&exchange=${encodeURIComponent(exchange)}&limit=2000`);
        if (!alive || token !== generation || !root.isConnected) return;
        const hours = Number(root.querySelector("#ml-range").value);
        const last = data.items.at(-1)?.window_end_ts_us;
        const scores = data.items.filter(s => !hours || s.window_start_ts_us >= last - hours * C.HOUR_US);
        let features = [];
        if (scores.length) {
          const page = await getJSON(`/symbols/${encodeURIComponent(symbol)}/features?exchange=${encodeURIComponent(exchange)}&from_ts_us=${scores[0].window_start_ts_us}&to_ts_us=${scores.at(-1).window_start_ts_us}&limit=2000`);
          features = page.items;
        }
        if (!alive || token !== generation || !root.isConnected) return;
        root.querySelector("#ml-coverage").textContent = `${scores.length} windows · event time${data.truncated ? " · capped at the newest 2,000 windows" : ""}`;
        box.innerHTML = scorePanels(scores, features, summary);
      } catch (err) {
        if (alive && token === generation && root.isConnected) box.innerHTML = emptyState("Could not load model scores", err.message);
      }
    }
    root.querySelector("#ml-symbol").addEventListener("change", loadScores);
    root.querySelector("#ml-range").addEventListener("change", loadScores);
    root.querySelector("#ml-refresh").addEventListener("click", loadScores);
    await loadScores();
  } catch (err) {
    if (root.isConnected) root.innerHTML = emptyState("Could not load the model", err.message);
  }
  return () => { alive = false; generation++; };
}
