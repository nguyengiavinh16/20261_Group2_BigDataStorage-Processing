import { esc, fmtUsd, fmtClock } from "./lib.js";

export async function renderMarket({ view, getJSON, emptyState }) {
  view.innerHTML = '<section class="page"><h1>Thị trường · O5</h1><p>Đang tải cửa sổ feature…</p></section>';
  try {
    const data = await getJSON("/market/summary");
    if (!data.rows) { view.innerHTML = emptyState("Chưa có feature", "Nạp Gold hoặc chạy sink để xem thị trường."); return; }
    const num = (x) => x == null ? "—" : Number(x).toFixed(2);
    view.innerHTML = `<section class="page"><h1>Thị trường · O5</h1>
      <p class="muted">${data.rows} cửa sổ 1 phút${data.truncated ? " · đã giới hạn số dòng; chọn khoảng nhỏ hơn qua API" : ""}. Ô trống nghĩa là chưa có baseline. Thời gian trong bảng là thời điểm dữ liệu.</p>
      <section class="panel"><h2>Coin bất thường · cửa sổ mới nhất mỗi sàn</h2>
      <table class="ov-table"><thead><tr><th>Symbol</th><th>Sàn</th><th>Thời điểm</th><th>Giá</th><th>Volume USD</th><th>Volume z</th></tr></thead><tbody>${data.top_symbols.map(r => `<tr><td>${esc(r.symbol)}</td><td>${esc(r.exchange)}</td><td>${esc(fmtClock(r.window_start_ts_us))}</td><td>${esc(r.close)}</td><td>${esc(fmtUsd(r.volume_usd))}</td><td>${num(r.volume_z)}</td></tr>`).join("")}</tbody></table></section>
      <section class="panel"><h2>Heatmap volume_z theo giờ UTC</h2><p>Trung bình các cửa sổ quan sát trong mỗi giờ; tách theo sàn.</p>
      <div class="heat-grid">${data.volume_z_hourly.map(r => `<div class="heat-cell" style="background:rgba(37,99,235,${Math.min(0.9, 0.08 + Math.abs(r.volume_z) / 20)})" title="${esc(r.symbol)} ${esc(r.exchange)} ${esc(r.hour)} · ${r.windows} windows"><strong>${esc(r.symbol)} · ${esc(r.exchange)}</strong><br>${esc(r.hour)}<br>${num(r.volume_z)}</div>`).join("")}</div></section></section>`;
  } catch (err) { view.innerHTML = emptyState("Không tải được thị trường", err.message); }
}

export async function renderQuality({ view, getJSON, emptyState }) {
  view.innerHTML = '<section class="page"><h1>Chất lượng dữ liệu · O7</h1><p>Đang tải…</p></section>';
  try {
    const { items, truncated } = await getJSON("/data-quality");
    if (!items.length) { view.innerHTML = emptyState("Chưa có báo cáo O7", "Nạp gold/data_quality_daily.parquet từ R4."); return; }
    const sources = [...new Set(items.map(r => r.source))];
    view.innerHTML = `<section class="page"><h1>Chất lượng dữ liệu · O7</h1>
      <label class="field">Nguồn<select id="quality-source"><option value="">Tất cả</option>${sources.map(s => `<option>${esc(s)}</option>`).join("")}</select></label>
      <p class="muted">Đọc gold.data_quality_daily. ${truncated ? "Dữ liệu bị giới hạn." : ""} Giá trị chưa đo hiển thị —.</p><div id="quality-body"></div></section>`;
    function draw() {
      const selected = view.querySelector("#quality-source").value;
      const rows = items.filter(r => !selected || r.source === selected);
      view.querySelector("#quality-body").innerHTML = `<section class="panel"><h2>Tỷ lệ hợp lệ theo nguồn và ngày</h2>${rows.map(r => {
        const pct = r.records_in ? r.records_valid / r.records_in * 100 : null;
        return `<div class="dq-row"><span>${esc(r.dt)} · ${esc(r.source)}</span><progress max="100" value="${pct ?? 0}"></progress><span>${pct == null ? "—" : pct.toFixed(2) + "%"}</span></div>`;
      }).join("")}</section><table class="ov-table"><thead><tr><th>Ngày</th><th>Nguồn</th><th>Đầu vào</th><th>Hợp lệ</th><th>Trùng</th><th>Schema lỗi</th><th>Gap</th><th>DLQ</th><th>Lag p95 ms</th></tr></thead><tbody>${rows.map(r => `<tr>${[r.dt, r.source, r.records_in, r.records_valid, r.duplicates, r.schema_errors, r.gaps, r.dlq_count, r.p95_ingest_lag_ms].map(v => `<td>${esc(v ?? "—")}</td>`).join("")}</tr>`).join("")}</tbody></table>`;
    }
    view.querySelector("#quality-source").addEventListener("change", draw);
    draw();
  } catch (err) { view.innerHTML = emptyState("Không tải được O7", err.message); }
}
