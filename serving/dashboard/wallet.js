// Wallet page (O3, MLS-07): GET /wallets/{address}/risk → risk, taint, nearest bad wallet, labels, flows.
// Every value from the API is written with textContent (common.js `h`), never innerHTML.
import { $, fmtDateTime, fmtNum, getJSON, h } from "./common.js";

const ADDRESS_RE = /^0x[0-9a-f]{40}$/;
const SOURCE_LABEL = {
  ofac: "OFAC SDN",
  darklist: "Darklist",
  opensanctions: "OpenSanctions",
  manual: "Gán thủ công",
};

function show(section) {
  for (const id of ["error", "notice", "result"]) $(`#${id}`).hidden = id !== section;
}

function fail(msg) {
  $("#error").textContent = msg;
  show("error");
}

function shortAddr(a) {
  return `${a.slice(0, 6)}…${a.slice(-4)}`;
}

function renderSummary(w) {
  $("#summary").replaceChildren(
    h("div", { class: "kv" }, [
      h("span", { class: `badge ${riskClass(w.risk_score)}` }, `rủi ro ${fmtNum(w.risk_score, 2)}`),
      h("span", {}, `taint ${fmtNum(w.taint_score, 2)}`),
      h("span", {}, `dữ liệu tới ${w.as_of_date}`),
      h("span", {}, `tính lúc ${fmtDateTime(w.computed_at_ts_us)}`),
    ])
  );
}

function riskClass(score) {
  if (score >= 0.9) return "sev-critical";
  if (score >= 0.7) return "sev-high";
  if (score >= 0.5) return "sev-medium";
  return "sev-low";
}

function renderPath(w) {
  const box = $("#path");
  box.replaceChildren();
  if (w.hops_to_nearest_bad === null || w.nearest_bad_address === null) {
    box.append(h("p", { class: "muted" }, "Không có ví bẩn nào trong đường đi đã biết."));
    return;
  }
  const source = SOURCE_LABEL[w.nearest_bad_source] || w.nearest_bad_source || "không rõ nguồn";
  if (w.hops_to_nearest_bad === 0) {
    box.append(h("p", {}, `Ví này nằm trong danh sách nhãn (${source}).`));
    return;
  }
  const hopText = `${w.hops_to_nearest_bad} bước`;
  box.append(
    h("div", { class: "path" }, [
      h("a", { class: "node", href: `wallet.html?addr=${encodeURIComponent(w.address)}` }, [
        h("span", { class: "node-label" }, "Ví này"),
        h("span", {}, shortAddr(w.address)),
      ]),
      h("span", { class: "edge" }, `── ${hopText} ──▶`),
      h("a", { class: "node node-bad", href: `wallet.html?addr=${encodeURIComponent(w.nearest_bad_address)}` }, [
        h("span", { class: "node-label" }, source),
        h("span", {}, shortAddr(w.nearest_bad_address)),
      ]),
    ])
  );
  if (w.hops_to_nearest_bad > 1) {
    box.append(h("p", { class: "muted" }, "Đường đi đầy đủ từng bước cần endpoint đồ thị (tùy chọn, P3). Hiện chỉ có số bước và ví gần nhất."));
  }
}

function renderLabels(w) {
  const box = $("#labels");
  box.replaceChildren();
  if (w.label_sources.length) {
    box.append(
      h("p", {}, "Nhãn trực tiếp: "),
      ...w.label_sources.map((s) => h("span", { class: "badge sev-high" }, SOURCE_LABEL[s] || s))
    );
  } else {
    box.append(h("p", { class: "muted" }, "Nhãn trực tiếp: không có."));
  }
  box.append(
    h("p", {}, `Là ví sàn: ${w.is_exchange_wallet ? "có. Rủi ro không lan truyền qua ví sàn." : "không."}`)
  );
}

function renderFlows(w) {
  const rows = [
    ["Tổng vào (USD)", fmtNum(w.total_in_usd, 0)],
    ["Tổng ra (USD)", fmtNum(w.total_out_usd, 0)],
    ["Số ví gửi vào (fan-in)", fmtNum(w.fan_in, 0)],
    ["Số ví nhận từ đây (fan-out)", fmtNum(w.fan_out, 0)],
    ["PageRank", w.pagerank === null ? "—" : Number(w.pagerank).toExponential(3)],
    ["Lần đầu thấy", w.first_seen_ts_us === null ? "—" : fmtDateTime(w.first_seen_ts_us)],
    ["Lần gần nhất thấy", w.last_seen_ts_us === null ? "—" : fmtDateTime(w.last_seen_ts_us)],
  ];
  $("#flows tbody").replaceChildren(...rows.map(([k, v]) => h("tr", {}, [h("th", {}, k), h("td", {}, v)])));
}

async function lookup(address) {
  const addr = address.trim().toLowerCase();
  if (!ADDRESS_RE.test(addr)) {
    fail("Địa chỉ phải gồm 0x và 40 ký tự hex viết thường.");
    return;
  }
  $("#addr").value = addr;
  show("notice");
  $("#notice").textContent = "Đang tra cứu…";
  try {
    const w = await getJSON(`/wallets/${addr}/risk`);
    $("#address").textContent = w.address;
    renderSummary(w);
    renderPath(w);
    renderLabels(w);
    renderFlows(w);
    show("result");
  } catch (err) {
    if (err.message.startsWith("404")) {
      $("#notice").textContent =
        "Chưa có dữ liệu rủi ro cho ví này. Đây không phải kết luận ví sạch: ví chưa có trong bản xuất batch hoặc rủi ro thấp hơn ngưỡng xuất.";
      show("notice");
    } else {
      fail(`Không tra cứu được: ${err.message}`);
    }
  }
}

$("#lookup").addEventListener("submit", (e) => {
  e.preventDefault();
  const addr = $("#addr").value.trim();
  if (addr) window.location.search = `?addr=${encodeURIComponent(addr.toLowerCase())}`;
});

const initial = new URLSearchParams(window.location.search).get("addr");
if (initial) lookup(initial);
