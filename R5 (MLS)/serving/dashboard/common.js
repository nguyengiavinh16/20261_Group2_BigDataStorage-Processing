// CryptoGuard dashboard helpers (MLS-05). Plain JS, no build step.
// Security: every value from the API is written with textContent (never innerHTML).

export function $(sel, root = document) {
  return root.querySelector(sel);
}

export function h(tag, attrs = {}, children = []) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") node.className = v;
    else if (k === "href") node.setAttribute("href", v);
    else node.setAttribute(k, v);
  }
  for (const c of [].concat(children)) {
    if (c === null || c === undefined || c === false) continue;
    node.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return node;
}

// *_ts_us (integer microseconds UTC) -> local time string. The API never formats times.
export function fmtTime(tsUs) {
  if (tsUs === null || tsUs === undefined) return "—";
  return new Date(Number(tsUs) / 1000).toLocaleTimeString();
}

export function fmtDateTime(tsUs) {
  if (tsUs === null || tsUs === undefined) return "—";
  return new Date(Number(tsUs) / 1000).toLocaleString();
}

export function fmtNum(x, digits = 2) {
  if (x === null || x === undefined || Number.isNaN(Number(x))) return "—";
  return Number(x).toLocaleString(undefined, { maximumFractionDigits: digits });
}

export async function getJSON(path, params = {}) {
  const url = new URL(path, window.location.origin);
  for (const [k, v] of Object.entries(params)) {
    if (v !== null && v !== undefined && v !== "") url.searchParams.set(k, v);
  }
  const res = await fetch(url);
  if (!res.ok) {
    const body = await res.json().catch(() => ({}));
    throw new Error(`${res.status}: ${body.detail || res.statusText}`);
  }
  return res.json();
}

export function severityBadge(sev) {
  return h("span", { class: `badge sev-${sev || "low"}` }, sev || "low");
}

// Reason row: code, value, and threshold, e.g. "VOLUME_Z_HIGH 14.2 (≥ 5)"
export function fmtValue(v) {
  if (typeof v === "number") return fmtNum(v, 3);
  return v === null || v === undefined ? "—" : String(v); // booleans such as INCOMPLETE_WINDOW
}

export function reasonText(r) {
  const thr = r.threshold !== null && r.threshold !== undefined ? ` (≥ ${fmtNum(r.threshold)})` : "";
  return `${r.code} ${fmtValue(r.value)}${thr}`;
}

export function alertCard(a) {
  const link = h("a", { href: `case.html?id=${encodeURIComponent(a.case_id)}` }, "Mở case →");
  return h("article", { class: "alert", "data-alert-id": a.alert_id }, [
    h("header", {}, [
      severityBadge(a.severity),
      h("strong", {}, ` ${fmtNum(a.risk_score, 2)} `),
      h("span", { class: "type" }, a.alert_type),
      " · ",
      h("span", { class: "symbol" }, a.symbol),
      " · ",
      a.exchange,
      " · ",
      h("time", {}, fmtTime(a.detected_at_ts_us)),
    ]),
    h("ul", { class: "reasons" }, a.reasons.map((r) => h("li", {}, reasonText(r)))),
    h("footer", {}, [link, h("span", { class: "muted" }, ` ${a.rule_version}`)]),
  ]);
}

export function setStatus(text, ok) {
  const node = $("#status");
  if (!node) return;
  node.textContent = text;
  node.className = ok ? "status ok" : "status warn";
}
