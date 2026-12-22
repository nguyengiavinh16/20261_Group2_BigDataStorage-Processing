import { esc, fmtUsd, fmtClock } from "./lib.js";
import { volumeHeatmap } from "./charts.js";

export async function renderMarket({ view, getJSON, emptyState }) {
  view.innerHTML = '<section class="page"><h1>Market</h1><p>Loading feature windows…</p></section>';
  try {
    const data = await getJSON("/market/summary");
    if (!data.rows) { view.innerHTML = emptyState("No features yet", "Load Gold data or run the sink to see the market."); return; }
    const num = (x) => x == null ? "—" : Number(x).toFixed(2);
    view.innerHTML = `<section class="page"><h1>Market</h1>
      <p class="muted">${data.rows} 1-minute windows${data.truncated ? " · rows were capped; request a smaller range through the API" : ""}. Empty cells mean no baseline yet. Times in the table are event times.</p>
      <section class="panel"><h2>Anomalous symbols · latest window per exchange</h2>
      <table class="ov-table"><thead><tr><th>Symbol</th><th>Exchange</th><th>Time</th><th>Price</th><th>Volume USD</th><th>Volume z-score</th></tr></thead><tbody>${data.top_symbols.map(r => `<tr><td>${esc(r.symbol)}</td><td>${esc(r.exchange)}</td><td>${esc(fmtClock(r.window_start_ts_us))}</td><td>${esc(r.close)}</td><td>${esc(fmtUsd(r.volume_usd))}</td><td>${num(r.volume_z)}</td></tr>`).join("")}</tbody></table></section>
      <section class="panel"><h2>Volume z-score heatmap by UTC hour</h2><p>Mean of the observed windows in each hour, split by exchange.</p>
      ${volumeHeatmap(data.volume_z_hourly)}</section></section>`;
  } catch (err) { view.innerHTML = emptyState("Could not load market data", err.message); }
}

export async function renderQuality({ view, getJSON, emptyState }) {
  view.innerHTML = '<section class="page"><h1>Data quality</h1><p>Loading…</p></section>';
  try {
    const { items, truncated } = await getJSON("/data-quality");
    if (!items.length) { view.innerHTML = emptyState("No data-quality report yet", "Run the data_quality_daily DAG to produce gold.data_quality_daily."); return; }
    const sources = [...new Set(items.map(r => r.source))];
    view.innerHTML = `<section class="page"><h1>Data quality</h1>
      <label class="field">Source<select id="quality-source"><option value="">All</option>${sources.map(s => `<option>${esc(s)}</option>`).join("")}</select></label>
      <p class="muted">Reads gold.data_quality_daily. ${truncated ? "Data is truncated." : ""} Unmeasured values show as —.</p><div id="quality-body"></div></section>`;
    function draw() {
      const selected = view.querySelector("#quality-source").value;
      const rows = items.filter(r => !selected || r.source === selected);
      view.querySelector("#quality-body").innerHTML = `<section class="panel"><h2>Valid record rate by source and day</h2>${rows.map(r => {
        const pct = r.records_in ? r.records_valid / r.records_in * 100 : null;
        return `<div class="dq-row"><span>${esc(r.dt)} · ${esc(r.source)}</span><progress max="100" value="${pct ?? 0}"></progress><span>${pct == null ? "—" : pct.toFixed(2) + "%"}</span></div>`;
      }).join("")}</section><table class="ov-table"><thead><tr><th>Date</th><th>Source</th><th>Input</th><th>Valid</th><th>Duplicates</th><th>Schema errors</th><th>Gap</th><th>DLQ</th><th>p95 lag (ms)</th></tr></thead><tbody>${rows.map(r => `<tr>${[r.dt, r.source, r.records_in, r.records_valid, r.duplicates, r.schema_errors, r.gaps, r.dlq_count, r.p95_ingest_lag_ms].map(v => `<td>${esc(v ?? "—")}</td>`).join("")}</tr>`).join("")}</tbody></table>`;
    }
    view.querySelector("#quality-source").addEventListener("change", draw);
    draw();
  } catch (err) { view.innerHTML = emptyState("Could not load the data-quality report", err.message); }
}
