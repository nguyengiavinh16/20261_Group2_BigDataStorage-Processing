// Feed page (O1): history from GET /alerts, then live pushes from /ws/alerts.
import { $, alertCard, getJSON, h, setStatus } from "./common.js";

const MAX_CARDS = 300;
const seen = new Set();
let socket = null;
let retryMs = 1000;

function filters() {
  return {
    alert_type: $("#f-type").value,
    symbol: $("#f-symbol").value.trim().toUpperCase(),
    min_risk: $("#f-risk").value,
  };
}

function showError(msg) {
  const node = $("#error");
  node.textContent = msg;
  node.hidden = !msg;
}

function prepend(alert) {
  if (seen.has(alert.alert_id)) return;
  seen.add(alert.alert_id);
  const feed = $("#feed");
  feed.prepend(alertCard(alert));
  while (feed.children.length > MAX_CARDS) feed.lastChild.remove();
}

async function loadHistory() {
  const f = filters();
  $("#feed").replaceChildren();
  seen.clear();
  try {
    const data = await getJSON("/alerts", { limit: 50, ...f, min_risk: f.min_risk || 0 });
    // oldest first so that prepend() leaves the newest on top
    for (const a of [...data.items].reverse()) prepend(a);
    showError("");
  } catch (err) {
    showError(`Không tải được lịch sử: ${err.message}`);
  }
}

function connect() {
  if (socket) socket.close();
  const f = filters();
  const params = new URLSearchParams();
  if (f.alert_type) params.set("alert_type", f.alert_type);
  if (f.symbol) params.set("symbol", f.symbol);
  if (Number(f.min_risk) > 0) params.set("min_risk", f.min_risk);
  const proto = window.location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(`${proto}://${window.location.host}/ws/alerts?${params}`);
  socket = ws;
  ws.onopen = () => {
    retryMs = 1000;
    setStatus("● live", true);
  };
  ws.onmessage = (ev) => prepend(JSON.parse(ev.data));
  ws.onclose = (ev) => {
    if (ws !== socket) return; // closed on purpose when filters changed: do not reconnect
    if (ev.code === 1008) {
      setStatus("bộ lọc không hợp lệ", false);
      return;
    }
    setStatus(`mất kết nối, thử lại sau ${Math.round(retryMs / 1000)} s`, false);
    setTimeout(connect, retryMs);
    retryMs = Math.min(retryMs * 2, 10000);
  };
}

async function refresh() {
  await loadHistory();
  connect();
}

for (const id of ["#f-type", "#f-symbol", "#f-risk"]) {
  $(id).addEventListener("change", refresh);
}
$("#f-symbol").addEventListener("keydown", (e) => {
  if (e.key === "Enter") refresh();
});

refresh();
