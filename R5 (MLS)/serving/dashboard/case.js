// Case page (O2): GET /cases/{id} → summary, reasons table, alerts, price/volume chart.
import { $, alertCard, fmtDateTime, fmtNum, fmtValue, getJSON, h } from "./common.js";

const MARKER = "#dc2626";
const BASE = "#64748b";

function showError(msg) {
  const node = $("#error");
  node.textContent = msg;
  node.hidden = !msg;
}

function renderSummary(c) {
  $("#title").textContent = c.case_id;
  $("#summary").replaceChildren(
    h("div", { class: "kv" }, [
      h("span", {}, c.symbol),
      h("span", {}, c.exchange),
      h("span", { class: `badge ${c.status === "open" ? "sev-high" : "sev-low"}` }, c.status),
      h("span", {}, `max rủi ro ${fmtNum(c.max_risk, 2)}`),
      h("span", {}, `${c.alert_count} alert`),
      h("span", {}, `từ ${fmtDateTime(c.first_alert_ts_us)}`),
      h("span", {}, `đến ${fmtDateTime(c.last_alert_ts_us)}`),
    ])
  );
}

function renderReasons(alerts) {
  const tbody = $("#reasons tbody");
  tbody.replaceChildren();
  for (const a of alerts) {
    for (const r of a.reasons) {
      tbody.append(
        h("tr", {}, [
          h("td", {}, a.alert_type),
          h("td", {}, r.code),
          h("td", {}, fmtValue(r.value)),
          h("td", {}, fmtNum(r.threshold, 3)),
        ])
      );
    }
  }
}

function renderAlerts(alerts) {
  $("#alerts").replaceChildren(...alerts.map((a) => alertCard(a)));
}

function renderChart(features, alerts) {
  const markedStarts = new Set(alerts.map((a) => a.window_start_ts_us));
  const labels = features.map((f) => new Date(f.window_start_ts_us / 1000).toISOString().slice(11, 16));
  const colors = features.map((f) => (markedStarts.has(f.window_start_ts_us) ? MARKER : BASE));
  new Chart($("#chart"), {
    data: {
      labels,
      datasets: [
        {
          type: "bar",
          label: "Volume (USD)",
          data: features.map((f) => f.volume_usd),
          backgroundColor: colors,
          yAxisID: "yVol",
        },
        {
          type: "line",
          label: "Giá đóng cửa",
          data: features.map((f) => f.close),
          borderColor: "#0f172a",
          pointRadius: 0,
          yAxisID: "yPrice",
        },
      ],
    },
    options: {
      animation: false,
      interaction: { mode: "index", intersect: false },
      scales: {
        yVol: { position: "left", title: { display: true, text: "Volume USD" } },
        yPrice: { position: "right", grid: { drawOnChartArea: false }, title: { display: true, text: "Giá" } },
      },
    },
  });
}

async function main() {
  const id = new URLSearchParams(window.location.search).get("id");
  if (!id) {
    showError("Thiếu tham số ?id=<case_id>");
    return;
  }
  try {
    const data = await getJSON(`/cases/${encodeURIComponent(id)}`);
    renderSummary(data.case);
    renderReasons(data.alerts);
    renderAlerts(data.alerts);
    renderChart(data.features, data.alerts);
    if (!data.features.length) showError("Không có feature trong khoảng này (dữ liệu seed hoặc chưa replay).");
  } catch (err) {
    showError(`Không mở được case: ${err.message}`);
  }
}

main();
