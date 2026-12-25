/* CryptoGuard terminal: replay of real Binance days, scored by R4's cg-pump-model-gold and the pump-v1 rule. */
const $ = (s, e = document) => e.querySelector(s), $$ = (s, e = document) => [...e.querySelectorAll(s)];
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => "&#" + c.charCodeAt(0) + ";");
const pct = (x, d = 1) => x == null || !isFinite(x) ? "–" : (x > 0 ? "+" : x < 0 ? "−" : "") + Math.abs(x).toFixed(d) + "%";
const cls = x => x == null ? "" : x > 0.05 ? "up" : x < -0.05 ? "dn" : "";
const usd = x => x == null ? "–" : "$" + (x >= 1e6 ? (x / 1e6).toFixed(2) + "M" : x >= 1e3 ? (x / 1e3).toFixed(1) + "K" : Math.round(x));
const mult = (u, b) => b > 0 ? (u / b >= 100 ? Math.round(u / b).toLocaleString("en-US") : (u / b).toFixed(1)) + "×" : "–";
const price = (x, q) => x == null ? "–" : q === 100 ? x.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 }) : x.toFixed(8);
const back = r => r.back == null || !(r.gain >= 2) ? "–" : r.back > 100 ? "All" : r.back.toFixed(0) + "%";
const hm = t => new Date(t * 6e4).toISOString().slice(11, 16);
const day = t => new Date(t * 6e4).toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
const sc = x => x == null ? "–" : x.toFixed(3);
const med = a => { a = a.filter(v => v != null && isFinite(v)).sort((x, y) => x - y); return a.length ? a[Math.floor((a.length - 1) / 2)] : null; };
const chips = (m, r) => (m ? `<span class="chip"><i></i>Model</span>` : "") + (r ? `<span class="chip r"><i></i>Rule</span>` : "") || `<span class="mut">None</span>`;
let D, score, shap, SESS, REC, MODEL, route = "monitor";
// Served by cg-api at /terminal/ the API is at the root; a standalone preview proxies it under api/.
const API = location.pathname.startsWith("/terminal") ? "/" : "api/";
const M = { si: 0, pos: 0, play: null, speed: 1, sel: null, al: null, span: 120, follow: true, sort: "pk", dir: -1, hover: null, live: null, err: "", toast: null, seen: new Set() };

/* ---------- small charts ---------- */
const tip = $("#tip");
document.addEventListener("mousemove", e => { const t = e.target.closest?.("[data-tip]"); if (!t) { if (!tip.dataset.x) tip.hidden = true; return; } showTip(e, t.dataset.tip); });
function showTip(e, s) { tip.hidden = false; tip.textContent = s; const r = tip.getBoundingClientRect(); tip.style.left = Math.min(innerWidth - r.width - 8, e.clientX + 14) + "px"; tip.style.top = Math.max(6, Math.min(innerHeight - r.height - 8, e.clientY + 14)) + "px"; }
function ticks(a, b, n = 4) { const r = (b - a) || 1, p = 10 ** Math.floor(Math.log10(r / n)), s = [1, 2, 5, 10].map(k => k * p).find(k => r / k <= n) || p * 10, o = []; for (let v = Math.ceil(a / s) * s; v <= b + 1e-9; v += s) o.push(+v.toPrecision(10)); return o; }
function lineChart(el, o) {                                   // o: xs, series[{y,c,name,dash}], band[lo,hi], y0,y1, yf, xf, xt[], marks[{x,t}], tip(i), h
  const W = el.clientWidth || 500, H = o.h || 220, L = 44, Rr = o.r ?? 14, T = 16, B = 24, n = o.xs.length;
  const all = [...o.series.flatMap(s => s.y), ...(o.band ? o.band.flat() : [])].filter(v => v != null), y0 = o.y0 ?? Math.min(0, ...all), y1 = o.y1 ?? Math.max(...all) * 1.06;
  const x = i => L + (W - L - Rr) * i / (n - 1), y = v => T + (H - T - B) * (1 - (v - y0) / (y1 - y0)), P = a => a.map((v, i) => v == null ? "" : `${x(i).toFixed(1)},${y(v).toFixed(1)}`).filter(Boolean).join(" ");
  el.innerHTML = `<svg viewBox="0 0 ${W} ${H}" height="${H}" role="img" aria-label="${esc(o.label)}">` + ticks(y0, y1).map(v => `<line x1="${L}" x2="${W - Rr}" y1="${y(v)}" y2="${y(v)}" stroke="var(--line)"/><text x="${L - 7}" y="${y(v) + 4}" text-anchor="end">${o.yf(v)}</text>`).join("")
    + o.xt.map(i => `<text x="${x(i)}" y="${H - 6}" text-anchor="middle">${o.xf(o.xs[i])}</text>`).join("")
    + (o.band ? `<polygon points="${P(o.band[0])} ${P(o.band[1]).split(" ").reverse().join(" ")}" fill="${o.series[0].c}" opacity=".18"/>` : "")
    + (o.marks || []).map(m => `<line x1="${x(m.x)}" x2="${x(m.x)}" y1="${T}" y2="${H - B}" stroke="var(--ink2)" stroke-dasharray="4 3"/><text class="i2" x="${x(m.x) + (m.end ? -6 : 6)}" y="${T - 4}" text-anchor="${m.end ? "end" : "start"}">${esc(m.t)}</text>`).join("")
    + o.series.map(s => `<polyline points="${P(s.y)}" fill="none" stroke="${s.c}" stroke-width="2" stroke-linejoin="round"/>`).join("") + `<g class="hv"></g><rect x="${L}" y="0" width="${W - L - Rr}" height="${H}" fill="transparent"/></svg>`;
  const svg = $("svg", el), g = $(".hv", el);
  svg.onmousemove = e => { const r = svg.getBoundingClientRect(), i = Math.max(0, Math.min(n - 1, Math.round(((e.clientX - r.left) / r.width * W - L) / (W - L - Rr) * (n - 1)))); g.innerHTML = `<line x1="${x(i)}" x2="${x(i)}" y1="${T}" y2="${H - B}" stroke="var(--ink3)"/>` + o.series.map(s => s.y[i] == null ? "" : `<circle cx="${x(i)}" cy="${y(s.y[i])}" r="4" fill="${s.c}" stroke="var(--panel)" stroke-width="2"/>`).join(""); tip.dataset.x = 1; showTip(e, o.tip(i)); };
  svg.onmouseleave = () => { g.innerHTML = ""; delete tip.dataset.x; tip.hidden = true; };
}
function columns(el, o) {                                      // o: labels, series[{y,c,name}], yf, tip(i), h, every
  const W = el.clientWidth || 500, H = o.h || 200, L = 40, T = 16, B = 24, n = o.labels.length, k = o.series.length, mx = Math.max(...o.series.flatMap(s => s.y)) || 1, bw = (W - L) / n, y = v => T + (H - T - B) * (1 - v / mx / 1.04), w = Math.min(34, (bw - 5) / k - 2);
  el.innerHTML = `<svg viewBox="0 0 ${W} ${H}" height="${H}" role="img" aria-label="${esc(o.label)}">` + ticks(0, mx, 4).map(v => `<line x1="${L}" x2="${W}" y1="${y(v)}" y2="${y(v)}" stroke="var(--line)"/><text x="${L - 7}" y="${y(v) + 4}" text-anchor="end">${o.yf ? o.yf(v) : v}</text>`).join("")
    + o.labels.map((l, i) => `<g data-tip="${esc(o.tip(i))}"><rect x="${L + i * bw}" y="${T}" width="${bw}" height="${H - T - B}" fill="transparent"/>` + o.series.map((s, j) => { const v = s.y[i], h = H - B - y(v), X = L + i * bw + bw / 2 - (k * (w + 2) - 2) / 2 + j * (w + 2); return v ? `<path d="M${X} ${H - B}v${-Math.max(0, h - 3)}q0 -3 3 -3h${w - 6}q3 0 3 3v${Math.max(0, h - 3)}z" fill="${s.c}"/>` : ""; }).join("") + "</g>" + (i % (o.every || 1) ? "" : `<text x="${L + i * bw + bw / 2}" y="${H - 6}" text-anchor="middle">${esc(l)}</text>`)).join("") + "</svg>";
}
function hbars(rows, o = {}) {                                 // rows: {n, v, txt, c, tip}
  const mx = o.max || Math.max(...rows.map(r => Math.abs(r.v))) || 1, neg = rows.some(r => r.v < 0), z = neg ? 50 : 0;
  return `<table>` + rows.map(r => { const w = Math.abs(r.v) / mx * (neg ? 50 : 100); return `<tr data-tip="${esc(r.tip || r.n + ": " + r.txt)}"><td style="padding-left:0;border:0;width:${o.w || 130}px">${esc(r.n)}</td><td style="border:0"><div style="position:relative;height:12px">${neg ? `<i style="position:absolute;left:50%;top:-4px;bottom:-4px;width:1px;background:var(--line2)"></i>` : ""}<i style="position:absolute;top:0;bottom:0;border-radius:2px;left:${r.v < 0 ? z - w : z}%;width:${Math.max(w, .4)}%;background:${r.c || o.c}"></i></div></td><td style="border:0;padding-right:0;width:${o.vw || 56}px">${r.txt}</td></tr>`; }).join("") + "</table>";
}

/* ---------- terminal chart: candles, volume, buy share, model score ---------- */
function termChart(el, read, S, o) {                           // o: from,to (minutes), ann[], thr, hover, h, onhover
  const W = el.clientWidth || 700, ax = S.q === 100 ? 66 : 78, big = o.h || 470, T = 8, G = 21, hp = Math.round((big - 3 * G - 26) * .53), hv = Math.round((big - 3 * G - 26) * .18), hb = Math.round((big - 3 * G - 26) * .11), hs = big - 3 * G - 26 - hp - hv - hb;
  const y1 = T + hp + G, y2 = y1 + hv + G, y3 = y2 + hb + G, xs = (W - ax) / (o.to - o.from), X = t => (t - o.from + .5) * xs, ix = [];
  for (let i = Math.max(0, at(S, o.from - 1) + 1); i < S.t.length && S.t[i] < o.to; i++) ix.push(i);
  if (!ix.length) { el.innerHTML = `<p class="none">No trades in this window.</p>`; read.innerHTML = ""; return; }
  let lo = Infinity, hi = -Infinity, vm = 0; for (const i of ix) { lo = Math.min(lo, S.l[i]); hi = Math.max(hi, S.h[i]); vm = Math.max(vm, S.u[i], S.b[i]); }
  const pad = (hi - lo) * .07 || hi * .001; lo -= pad; hi += pad; const Y = v => T + hp * (1 - (v - lo) / (hi - lo)), V = v => y1 + hv * (1 - v / vm), K = v => y2 + hb * (1 - v), Q = v => y3 + hs * (1 - v), bw = Math.max(1, Math.min(11, xs * .68));
  let s = `<svg viewBox="0 0 ${W} ${big}" height="${big}" role="img" aria-label="${esc(o.label)}">`;
  for (const v of ticks(lo, hi, 5)) s += `<line x1="0" x2="${W - ax}" y1="${Y(v)}" y2="${Y(v)}" stroke="var(--line)"/><text x="${W - ax + 7}" y="${Y(v) + 4}">${price(v, S.q)}</text>`;
  const step = [5, 10, 15, 30, 60].find(k => (o.to - o.from) / k <= W / 85) || 120; for (let t = Math.ceil(o.from / step) * step; t < o.to; t += step) s += `<line x1="${X(t)}" x2="${X(t)}" y1="${T}" y2="${big - 18}" stroke="var(--line)" opacity=".55"/>` + (X(t) > 18 && X(t) < W - ax - 16 ? `<text x="${X(t)}" y="${big - 3}" text-anchor="middle">${hm(t)}</text>` : "");
  const lab = (y, a, b) => `<text class="i2" x="2" y="${y - 6}">${a}</text><text x="${W - ax + 7}" y="${y + 9}">${b}</text>`;
  s += lab(y1, "Volume per minute, USD", usd(vm)) + lab(y2, "Buy share", "100%") + lab(y3, "Model score", "1.0");
  s += `<line x1="0" x2="${W - ax}" y1="${K(.5)}" y2="${K(.5)}" stroke="var(--line2)"/>`;
  let a = "", b = "", v1 = "", bl = "", sl = "", kb = "";
  for (const i of ix) {
    const x = X(S.t[i]), up = S.c[i] >= S.o[i], c = up ? "var(--up)" : "var(--down)", t = Y(Math.max(S.o[i], S.c[i])), h = Math.max(1.2, Math.abs(Y(S.o[i]) - Y(S.c[i])));
    a += `<path d="M${x.toFixed(1)} ${Y(S.h[i]).toFixed(1)}V${t.toFixed(1)}M${x.toFixed(1)} ${(t + h).toFixed(1)}V${Y(S.l[i]).toFixed(1)}" stroke="${c}"/><rect x="${(x - bw / 2).toFixed(1)}" y="${t.toFixed(1)}" width="${bw.toFixed(1)}" height="${h.toFixed(1)}" fill="${up && bw > 3 ? "#fff" : c}" stroke="${c}"/>`;
    const vh = y1 + hv - V(S.u[i]); if (vh > .3) v1 += `<rect x="${(x - bw / 2).toFixed(1)}" y="${V(S.u[i]).toFixed(1)}" width="${bw.toFixed(1)}" height="${vh.toFixed(1)}" fill="${(S.z[i] ?? 0) >= 5 ? "var(--ink)" : "var(--ink3)"}"/>`;
    bl += `${x.toFixed(1)},${V(S.b[i]).toFixed(1)} `; if (S.k[i] != null) { const k = K(S.k[i]), m = K(.5); kb += `<rect x="${(x - bw / 2).toFixed(1)}" y="${Math.min(k, m).toFixed(1)}" width="${bw.toFixed(1)}" height="${Math.max(.8, Math.abs(k - m)).toFixed(1)}" fill="${k < m ? "var(--up)" : "var(--down)"}"/>`; }
    if (S.s[i] != null) sl += `${x.toFixed(1)},${Q(S.s[i]).toFixed(1)} `;
  }
  s += v1 + `<polyline points="${bl}" fill="none" stroke="var(--rule)" stroke-width="1.5"/>` + kb + `<line x1="0" x2="${W - ax}" y1="${Q(o.thr)}" y2="${Q(o.thr)}" stroke="var(--ink2)" stroke-dasharray="4 3"/><polyline points="${sl}" fill="none" stroke="var(--model)" stroke-width="1.6" stroke-linejoin="round"/>` + a;
  for (const n of o.ann || []) if (n >= o.from && n < o.to) { const e = X(n) > W * .6; s += `<line x1="${X(n)}" x2="${X(n)}" y1="${T}" y2="${y3 + hs}" stroke="var(--ink2)" stroke-dasharray="5 4"/><text class="i2" x="${X(n) + (e ? -7 : 7)}" y="${T + 10}" text-anchor="${e ? "end" : "start"}">Pump announced ${hm(n)}</text>`; }
  for (const i of alertsOf("", S, o.upto ?? Infinity).flatMap(m => m.hits)) { const t = S.t[i]; if (t < o.from || t >= o.to) continue; if (S.M.has(i)) { const y = Math.max(T + 22, Y(S.h[i]) - 12); s += `<circle cx="${X(t)}" cy="${y}" r="5.5" fill="var(--model)" stroke="var(--bg)" stroke-width="2"/>`; } if (S.R.has(i)) { const y = Math.min(T + hp - 3, Y(S.l[i]) + 17), x = X(t); s += `<path d="M${x} ${y - 11}l6.5 11h-13z" fill="var(--rule)" stroke="var(--bg)" stroke-width="2"/>`; } }
  const L = ix[ix.length - 1], pY = Y(S.c[L]); if (o.last) s += `<line x1="0" x2="${W - ax}" y1="${pY}" y2="${pY}" stroke="var(--ink2)" stroke-dasharray="1 3"/><rect x="${W - ax + 1}" y="${pY - 9}" width="${ax - 1}" height="18" rx="2" fill="var(--ink)"/><text x="${W - ax + 7}" y="${pY + 4}" style="fill:#fff">${price(S.c[L], S.q)}</text>`;
  el.innerHTML = s + `<line class="cx" y1="${T}" y2="${y3 + hs}" stroke="var(--ink3)" visibility="hidden"/></svg>`;
  const svg = $("svg", el), cx = $(".cx", el);
  const show = i => { read.innerHTML = [["", hm(S.t[i])], ["O", price(S.o[i], S.q)], ["H", price(S.h[i], S.q)], ["L", price(S.l[i], S.q)], ["C", price(S.c[i], S.q)], ["1m", pct((S.c[i] / S.o[i] - 1) * 100)], ["Vol", usd(S.u[i]) + " (" + mult(S.u[i], S.b[i]) + ")"], ["z", S.z[i] == null ? "–" : S.z[i].toFixed(1)], ["Buy", S.k[i] == null ? "–" : (S.k[i] * 100).toFixed(0) + "%"], ["Trades", fmtN(S.n[i])], ["Score", sc(S.s[i])]].map(([k, v]) => `<span>${k} <b>${v}</b></span>`).join(""); };
  const hov = t => { const i = t == null ? L : Math.max(ix[0], Math.min(L, at(S, t))); show(i); cx.setAttribute("visibility", t == null ? "hidden" : "visible"); cx.setAttribute("x1", X(S.t[i])); cx.setAttribute("x2", X(S.t[i])); };
  svg.onmousemove = e => { const r = svg.getBoundingClientRect(), t = Math.floor(o.from + (e.clientX - r.left) / r.width * W / xs); hov(t); o.onhover?.(t); }; svg.onmouseleave = () => { hov(null); o.onhover?.(null); };
  hov(o.hover ?? null);
}
const chartKey = `<div class="key"><span><i class="hol"></i>Price up</span><span><i class="fil"></i>Price down</span><span><i style="background:var(--model)"></i>Model alert</span><span><i class="tri" style="background:var(--rule)"></i>Rule alert</span><span><i class="ln" style="background:var(--rule)"></i>Normal volume for the hour</span><span><i class="dash"></i>Model threshold ${D_THR()}</span><span class="mut">One alert per pair per ${COOL} min</span></div>`;
function D_THR() { return "{thr}"; }
function spark(S, a, b, w = 62, h = 20) { let i = Math.max(0, at(S, a)), p = []; for (; i < S.t.length && S.t[i] < b; i++) p.push([S.t[i], S.c[i]]); if (p.length < 2) return `<svg style="width:${w}px;height:${h}px"></svg>`; const v = p.map(x => x[1]), lo = Math.min(...v), r = Math.max(...v) - lo || 1; return `<svg viewBox="0 0 ${w} ${h}" style="width:${w}px;height:${h}px;display:inline-block;vertical-align:middle" aria-hidden="true"><polyline points="${p.map(x => ((Math.max(a, x[0]) - a) / (b - a) * w).toFixed(1) + "," + (h - 2 - (x[1] - lo) / r * (h - 4)).toFixed(1)).join(" ")}" fill="none" stroke="var(--ink2)" stroke-width="1.3"/></svg>`; }

/* ---------- monitor ---------- */
const cur = () => M.live || SESS[M.si];
const label = s => s.live ? "Live" : day(s.t0);
function rowsAt(s, p) {
  return Object.entries(s.S).map(([sym, S]) => {
    const i = at(S, p - 1), j = at(S, p - 61); let pk = 0, u = 0, b = 0, z = null, u60 = 0, n60 = 0, hi = 0, lo = Infinity;
    for (let k = i; k >= 0 && S.t[k] >= p - 60; k--) { u60 += S.u[k]; n60 += S.n[k]; hi = Math.max(hi, S.h[k]); lo = Math.min(lo, S.l[k]); if (S.t[k] >= p - 15) pk = Math.max(pk, S.s[k] ?? 0); if (S.t[k] >= p - 5) { u += S.u[k]; z = Math.max(z ?? -99, S.z[k] ?? -99); } }
    b = i < 0 ? 0 : S.b[i] * 5; const al = alertsOf(sym, S, p), A = al[al.length - 1];
    return { sym, S, i, last: i < 0 ? null : S.c[i], ch: i < 0 ? null : (S.c[i] / (j >= 0 ? S.c[j] : S.o[0]) - 1) * 100, vx: b ? u / b : 0, z, pk, now: i < 0 ? null : S.s[i], u60, n60, hi, lo, al, hot: A && p - A.last <= 30 };
  });
}
function drawMonitor() {
  const v = $("#view");
  v.innerHTML = `<div class="bar" id="bar"></div><div id="toast"></div><div class="kpis" id="kpis"></div><div class="mon"><section class="col c1"><div class="ph">Pairs <small>Click a pair to chart it</small></div><div id="scr"></div></section><section class="col c2"><div class="sym" id="sym"></div><div class="read" id="read"></div><div id="chart" style="padding-left:14px"></div>${chartKey.replace("{thr}", D.thr.toFixed(3))}<div class="map"><div class="ph">Model score by pair <small>Peak in each 5 minutes</small></div><div id="map" style="padding:0 14px"></div></div></section><section class="col c3"><div class="ph">Alerts <small id="acnt"></small></div><div class="feed" id="feed"></div><div class="why" id="why"></div></section></div>`;
  drawBar(); tick(true);
}
function drawBar() {
  const s = cur(), live = !!M.live;
  $("#bar").innerHTML = `<select id="day" aria-label="Market session">${SESS.map((x, i) => `<option value="${i}" ${!live && i === M.si ? "selected" : ""}>Replay · ${label(x)}</option>`).join("")}<option value="live" ${live ? "selected" : ""}>Live · BTC, ETH</option></select>` + (live ? `<span class="mut">${esc(M.err || liveNote())}</span><span class="clock" id="clock" style="margin-left:auto"></span>` :
    `<button class="btn main" id="play">${M.play ? "Pause" : "Play"}</button><div class="seg" role="group" aria-label="Replay speed">${[1, 4, 12].map(k => `<button data-sp="${k}" class="${M.speed === k ? "on" : ""}" aria-pressed="${M.speed === k}">${k} min/s</button>`).join("")}</div><span class="clock" id="clock"></span><div class="scrub"><input type="range" id="scrub" aria-label="Replay time" min="${s.t0 + 30}" max="${s.t1 + 1}">${s.hits.map(a => `<i style="left:calc(8px + (100% - 16px) * ${(a.t - s.t0 - 29) / (s.t1 - s.t0 - 29)})"></i>`).join("")}</div><button class="btn" id="next">Next alert</button><label class="chk"><input type="checkbox" id="follow" ${M.follow ? "checked" : ""}>Follow alerts</label>`);
  $("#day").onchange = e => e.target.value === "live" ? goLive() : setSession(+e.target.value);
  if (live) return;
  $("#play").onclick = () => play(!M.play); $$("[data-sp]").forEach(b => b.onclick = () => { M.speed = +b.dataset.sp; if (M.play) play(true); drawBar(); tick(); });
  $("#scrub").oninput = e => { play(false); seek(+e.target.value); }; $("#follow").onchange = e => M.follow = e.target.checked;
  $("#next").onclick = () => { const n = s.hits.find(a => a.t + 1 > M.pos) || s.hits[0]; if (n) { const p = n.t + 1; if (p <= M.pos) M.pos = s.t0 + 30; markSeen(n.t); M.pos = p; onStep(); tick(); } };
}
function markSeen(t) { M.seen = new Set(cur().hits.filter(a => a.t < t).map(a => a.sym + a.t)); }
function seek(p) { M.pos = p; markSeen(p); M.toast = null; M.al = null; tick(); }
function setSession(i) { stopLive(); play(false); M.si = i; const s = SESS[i]; M.sel = s.ann[0][0]; M.pos = s.ann[0][1] - 8; markSeen(M.pos); M.toast = null; M.al = null; if (route === "monitor") drawMonitor(); }
function play(on) { clearInterval(M.play); M.play = on ? setInterval(() => { if (M.pos > cur().t1) return play(false); M.pos++; onStep(); if (route === "monitor") tick(); }, 1000 / M.speed) : null; const b = $("#play"); if (b) b.textContent = on ? "Pause" : "Play"; }
function onStep() {
  const s = cur(), fresh = s.hits.filter(a => a.t < M.pos && !M.seen.has(a.sym + a.t)); if (!fresh.length) return;
  const up = a => s.S[a.sym].h[a.i] / s.S[a.sym].o[a.i]; fresh.forEach(a => M.seen.add(a.sym + a.t)); fresh.sort((a, b) => up(b) - up(a));
  M.toast = { ...fresh[0], others: fresh.slice(1).map(a => a.sym), fresh: true }; if (M.follow) { M.sel = fresh[0].sym; M.al = null; }
}
function tick() {
  const s = cur(), p = M.pos, rows = rowsAt(s, p), lastHit = a => s.S[a.sym].t[a.hits[a.hits.length - 1]], feed = rows.flatMap(r => r.al).sort((a, b) => lastHit(b) - lastHit(a) || s.S[b.sym].h[b.pk] / s.S[b.sym].o[b.pk] - s.S[a.sym].h[a.pk] / s.S[a.sym].o[a.pk]);
  $("#clock").textContent = hm(p); if ($("#scrub")) $("#scrub").value = p;
  $("#src").textContent = s.live ? "Live from the CryptoGuard API, UTC" : `Replay of real Binance trading, ${label(s)}, UTC`;
  const T = M.toast, tb = $("#toast");
  if (!T) tb.innerHTML = ""; else if (T.fresh || !tb.firstChild) { const S = s.S[T.sym], i = T.i; T.fresh = false; tb.innerHTML = `<div class="toast new" role="alert"><b>Possible pump: ${esc(T.sym)}</b><span>${hm(T.t + 1)} UTC</span><span>${pct((S.c[i] / S.o[i] - 1) * 100)} in one minute, high ${pct((S.h[i] / S.o[i] - 1) * 100)}</span><span>Volume ${mult(S.u[i], S.b[i])} normal</span><span>${chips(S.M.has(i), S.R.has(i))}</span><span>Score ${sc(S.s[i])}</span>${T.others.length ? `<span>Also flagged: ${esc(T.others.join(", "))}</span>` : ""}<button class="btn" id="tx">Dismiss</button></div>`; $("#tx").onclick = () => { M.toast = null; tb.innerHTML = ""; }; }
  const top = [...rows].sort((a, b) => (b.now ?? 0) - (a.now ?? 0))[0], anom = rows.filter(r => (r.z ?? 0) >= 5);
  $("#kpis").innerHTML = [["Active alerts, last 30 min", rows.filter(r => r.hot).length], ["Alerts this session", `${feed.length} <small>${feed.filter(a => a.tm != null).length} model, ${feed.filter(a => a.tr != null).length} rule</small>`], ["Highest score now", `${sc(top.now)} <small>${esc(top.sym)}</small>`], ["Volume anomalies, 5 min", `${anom.length} <small>of ${rows.length} pairs</small>`], ["Biggest move, 1 h", (x => `<span style="display:inline;color:inherit;font-size:inherit" class="${cls(x.ch)}">${pct(x.ch)}</span> <small>${esc(x.sym)}</small>`)([...rows].sort((a, b) => Math.abs(b.ch ?? 0) - Math.abs(a.ch ?? 0))[0])], ["Volume traded, 1 h", usd(rows.reduce((a, r) => a + r.u60, 0))]].map(([k, x]) => `<div class="kpi"><span>${k}</span><b>${x}</b></div>`).join("");
  /* screener */
  const key = { sym: r => r.sym, ch: r => r.ch ?? -999, vx: r => r.vx, pk: r => r.pk }[M.sort]; rows.sort((a, b) => (key(a) > key(b) ? 1 : -1) * M.dir);
  $("#scr").innerHTML = `<table><thead><tr>${[["sym", "Pair"], ["", "1 h"], ["ch", "Change"], ["vx", "Volume"], ["pk", "Score 15m"]].map(([k, n]) => `<th>${k ? `<button data-k="${k}" class="${M.sort === k ? "on" : ""}">${n}${M.sort === k ? (M.dir < 0 ? " ↓" : " ↑") : ""}</button>` : n}</th>`).join("")}</tr></thead><tbody>${rows.map(r => `<tr class="row ${r.sym === M.sel ? "sel" : ""} ${r.hot ? "hot" : ""}" data-s="${esc(r.sym)}"><td><button class="lnk">${esc(r.sym.replace("-BTC", ""))}<span class="mut" style="font-weight:400">${r.sym.endsWith("-BTC") ? "/BTC" : ""}</span></button></td><td>${spark(r.S, p - 60, p)}</td><td class="${cls(r.ch)}">${pct(r.ch)}</td><td>${r.vx >= 100 ? Math.round(r.vx) : r.vx.toFixed(1)}×</td><td><span class="meter"><i style="width:${r.pk * 100}%"></i></span>${sc(r.pk)}</td></tr>`).join("")}</tbody></table>`;
  $$("#scr tr.row").forEach(x => x.onclick = () => { M.sel = x.dataset.s; M.al = null; tick(); }); $$("#scr th button").forEach(b => b.onclick = () => { if (M.sort === b.dataset.k) M.dir *= -1; else { M.sort = b.dataset.k; M.dir = b.dataset.k === "sym" ? 1 : -1; } tick(); });
  /* chart */
  const r = rows.find(x => x.sym === M.sel) || rows[0]; M.sel = r.sym; const S = r.S;
  $("#sym").innerHTML = `<h1>${esc(r.sym)}</h1><span class="px">${price(r.last, S.q)}</span><span class="${cls(r.ch)}" style="font-size:16px">${pct(r.ch)}</span><dl>${[["1h high", price(r.hi, S.q)], ["1h low", price(r.lo, S.q)], ["1h volume", usd(r.u60)], ["1h trades", fmtN(r.n60)]].map(([a, b]) => `<div><dt>${a}</dt><dd>${b}</dd></div>`).join("")}</dl><div class="seg" role="group" aria-label="Chart range">${[60, 120, 240].map(k => `<button data-r="${k}" class="${M.span === k ? "on" : ""}" aria-pressed="${M.span === k}">${k / 60}h</button>`).join("")}</div>`;
  $$("#sym [data-r]").forEach(b => b.onclick = () => { M.span = +b.dataset.r; tick(); });
  const ann = (s.ann || []).filter(a => a[0] === r.sym && a[1] < p).map(a => a[1]), from = s.live ? p - M.span : Math.max(s.t0, p - M.span);
  termChart($("#chart"), $("#read"), S, { from, to: Math.max(p, from + 60) + 3, upto: p, ann, thr: D.thr, hover: M.hover, last: true, h: 470, onhover: t => M.hover = t, label: `${r.sym} one-minute candles with volume, buy share and model score`, ...cutAt(S, p) });
  /* map */
  const W = $("#map").clientWidth, e0 = Math.floor((p - 1) / 5) * 5, C = s.live ? 48 : Math.max(12, Math.min(48, Math.floor((e0 - s.t0) / 5) + 1)), x0 = e0 - (C - 1) * 5, cw = (W - 74) / C, order = [...rows].sort((a, b) => a.sym < b.sym ? -1 : 1); let g = "";
  order.forEach((q, y) => { const m = new Array(C).fill(null), f = new Set(); for (let i = q.i; i >= 0 && q.S.t[i] >= x0; i--) { const c = Math.floor((q.S.t[i] - x0) / 5); m[c] = Math.max(m[c] ?? 0, q.S.s[i] ?? 0); if (q.S.M.has(i) || q.S.R.has(i)) f.add(c); } g += `<g data-s="${esc(q.sym)}"><text x="0" y="${y * 14 + 10}" class="${q.sym === M.sel ? "i" : ""}">${esc(q.sym)}</text>` + m.map((v, c) => v == null ? "" : `<rect x="${(74 + c * cw).toFixed(1)}" y="${y * 14}" width="${(cw - 1.5).toFixed(1)}" height="12" rx="1.5" fill="${f.has(c) ? "var(--alert)" : `color-mix(in srgb, var(--model) ${Math.round(6 + v ** 3 * 82)}%, var(--panel))`}" data-tip="${esc(q.sym)}, ${hm(x0 + c * 5)}\nPeak score ${v.toFixed(3)}${f.has(c) ? "\nAlert" : ""}"/>`).join("") + "</g>"; });
  $("#map").innerHTML = `<svg viewBox="0 0 ${W} ${order.length * 14 + 18}" height="${order.length * 14 + 18}" role="img" aria-label="Peak model score per pair in five-minute steps">${g}${[0, .25, .5, .75, 1].map(f => Math.round(f * (C - 1))).map(c => `<text x="${74 + c * cw + cw / 2}" y="${order.length * 14 + 14}" text-anchor="middle">${hm(x0 + c * 5)}</text>`).join("")}</svg><div class="key" style="padding:4px 0 0"><span><i style="border-radius:2px;background:color-mix(in srgb,var(--model) 10%,var(--panel))"></i>Low score</span><span><i style="border-radius:2px;background:var(--model)"></i>High score</span><span><i style="border-radius:2px;background:var(--alert)"></i>Alert raised</span></div>`;
  $$("#map g[data-s]").forEach(x => x.onclick = () => { M.sel = x.dataset.s; M.al = null; tick(); });
  /* feed and explanation */
  $("#acnt").textContent = feed.length ? "Newest first" : "";
  $("#feed").innerHTML = feed.length ? feed.map(a => { const S = s.S[a.sym], i = a.pk, id = a.sym + a.t; return `<button class="al ${M.al === id ? "on" : ""}" data-id="${esc(id)}" data-s="${esc(a.sym)}"><time>${hm(lastHit(a) + 1)}</time><b>${esc(a.sym)}</b><span>${chips(a.tm != null, a.tr != null)}</span><span class="l2">Strongest at ${hm(S.t[i] + 1)}: high ${pct((S.h[i] / S.o[i] - 1) * 100)}, volume ${mult(S.u[i], S.b[i])}${lastHit(a) > a.t ? `. First flagged ${hm(a.t + 1)}` : ""}</span></button>`; }).join("") : `<p class="none">${s.live ? "No alerts in the last hours." : "No alerts yet. Press Play, or Next alert to jump to one."}</p>`;
  $$("#feed .al").forEach(b => b.onclick = () => { M.sel = b.dataset.s; M.al = b.dataset.id; tick(); });
  const A = feed.find(a => a.sym + a.t === M.al) || r.al[r.al.length - 1]; $("#why").innerHTML = why(A, A ? s.S[A.sym] : S, r);
}
function cutAt(S, p) { return S.t[S.t.length - 1] < p ? {} : { to: Math.max(p, 0) }; }
const memo = new Map();
function shapAt(S, i) { let m = memo.get(S); if (!m) memo.set(S, m = new Map()); if (!m.has(i)) { const x = fullVector(S, i); m.set(i, { x, con: shap(x) }); } return m.get(i); }
function why(A, S, r) {
  const i = A ? (A.tr != null ? at(S, A.tr) : A.pk) : r.i; if (i < 0) return "";
  const c = ruleChecks({ z: S.z[i], p: (S.c[i] / S.o[i] - 1) * 100, k: S.k[i], n: S.n[i] }), rec = A && REC.find(x => x.sym === A.sym && x.day === new Date(A.t * 6e4).toISOString().slice(0, 10) && [x.tm, x.tr].some(t => t != null && t >= A.t && t <= A.last));
  return `<div class="ph">${A ? "Why " + esc(A.sym) + " was flagged" : esc(r.sym) + " now"} <small>${A ? "Minute ending " : ""}${hm(S.t[i] + 1)}</small></div>` + explain(c, S.s[i], S.s[i] == null ? null : shapAt(S, i)) + (rec ? `<p class="none"><a href="#case-${rec.id}">Open full case</a></p>` : "");
}
const conds = c => c.map(x => `<div class="cond ${x.ok ? "ok" : ""}"><span>${x.name}</span><b>${x.v == null ? "–" : x.f(x.v)}</b><em>${x.ok ? "Met" : "Needs " + x.f(x.min).replace("+", "").replace(".0", "")}</em><div class="t"><i style="width:${Math.max(0, Math.min(100, (x.v ?? 0) / x.max * 100))}%"></i><u style="left:${x.min / x.max * 100}%"></u></div></div>`).join("");
const xr = v => Math.exp(v).toFixed(v > 2.3 ? 0 : 1) + "×", FX = [v => pct(v), v => v.toFixed(1), v => (v * 100).toFixed(0) + "%", v => fmtN(Math.expm1(v)), v => mult(Math.expm1(v), 1), v => v.toFixed(1) + "%", v => pct(v), v => pct(v), v => pct(v), v => pct(v), xr, xr, v => mult(Math.expm1(v), 1), v => pct(v), v => (v * 100).toFixed(0) + "%", v => v.toFixed(1), v => v.toFixed(1), xr];
const fx = (i, v) => v == null || !isFinite(v) ? "–" : FX[i](v);
function contrib(t, top = 8) { const rows = FEATS.map((n, i) => ({ n, v: t.con[i], txt: fx(i, t.x[i]), tip: `${n}: ${fx(i, t.x[i])}\n${t.con[i] > 0 ? "Raises" : "Lowers"} the score by ${Math.abs(t.con[i]).toFixed(2)} log-odds` })).sort((a, b) => Math.abs(b.v) - Math.abs(a.v)), rest = rows.slice(top).reduce((a, r) => a + r.v, 0); return hbars(rows.slice(0, top), { c: "var(--model)", w: 136, vw: 50 }) + `<p class="none" style="padding:2px 0 0">${rows.length - top} smaller inputs together: ${rest > 0 ? "+" : "−"}${Math.abs(rest).toFixed(2)} log-odds</p>`; }
function explain(c, s, t) { const ok = c.filter(x => x.ok).length; return `<p class="sub"><span class="chip r"><i></i></span> Rule: ${ok} of 4 conditions met${ok === 4 ? ", so it fired" : ", so it did not fire"}</p>${conds(c)}<p class="sub"><span class="chip"><i></i></span> Model: score ${sc(s)}, ${s >= D.thr ? "above" : "below"} the ${D.thr.toFixed(3)} threshold</p>` + (t ? `<div style="padding:2px 14px" >${contrib(t)}</div><p class="none" style="padding-top:2px">Bars to the right raise the score, bars to the left lower it.</p>` : ""); }

/* ---------- live ---------- */
let liveTimer;
async function goLive() {
  play(false); M.toast = null; M.al = null; M.err = "";
  const load = async () => {
    const out = {};
    for (const s of ["BTC-USDT", "ETH-USDT"]) {
      const r = await fetch(`${API}symbols/${s}/features?exchange=binance&limit=${LOOK + 60}`); if (!r.ok) throw new Error("HTTP " + r.status);
      const items = (await r.json()).items; if (!items.length) throw new Error("no recent data");
      const a = await fetch(`${API}alerts?symbol=${s}&exchange=binance&from_ts_us=${items[0].window_start_ts_us}&limit=200`).then(x => x.ok ? x.json() : { items: [] }).catch(() => ({ items: [] }));
      out[s] = fromApi(items, score, D.thr, a.items || []);
    }
    return out;
  };
  try { const S = await load(); M.live = { live: true, S, hits: [], ann: [] }; M.pos = Math.max(...Object.values(S).map(x => x.t[x.t.length - 1])) + 1; M.sel = "BTC-USDT"; }
  catch (e) { M.err = "Live data is only available where the CryptoGuard API is reachable (VPS preview). Showing the replay instead."; drawBar(); $("#day").value = String(M.si); $("#toast").innerHTML = `<p class="none" role="status">${esc(M.err)}</p>`; M.err = ""; return; }
  drawMonitor(); clearInterval(liveTimer);
  liveTimer = setInterval(async () => { try { const S = await load(); if (!M.live) return; M.live.S = S; M.pos = Math.max(...Object.values(S).map(x => x.t[x.t.length - 1])) + 1; M.err = ""; } catch (e) { M.err = "Lost connection to the API. Retrying."; } if (route === "monitor") { drawBar(); tick(); } }, 20000);
}
function liveNote() {
  const S = M.live && Object.values(M.live.S)[0], warm = S && S.warm != null;
  return `Reads the CryptoGuard API every 20 seconds. Alert marks are the live detector's own alerts (model ${MODEL.model_version}). ${warm ? "" : "The look-back inputs fill up over the first 6 hours of data shown. "}The model was trained on small coins priced in BTC, so scores for BTC and ETH are only indicative.`;
}
function stopLive() { clearInterval(liveTimer); M.live = null; M.err = ""; }

/* ---------- alerts ---------- */
const F = { out: "all", det: "all", yr: "all", q: "", sort: "t", dir: -1 };
const outcome = r => !r.ok ? "f" : r.tm == null && r.tr == null ? "m" : "y", OUT = { y: "Known pump", f: "Not in list", m: "Missed" };
const when = r => r.tm ?? r.tr ?? r.ann;
function drawAlerts() {
  $("#view").innerHTML = `<div class="page"><h1>Alerts</h1><p class="lead">Every alert in R4's test period (${day(D.split.test_start)} to January 2021), checked against the public list of announced pumps. Open a row for the full case.</p><div class="filters"><div class="seg" role="group" aria-label="Outcome">${[["all", "All"], ["y", OUT.y], ["f", OUT.f], ["m", OUT.m]].map(([k, n]) => `<button data-o="${k}">${n}</button>`).join("")}</div><select id="fd" aria-label="Detected by"><option value="all">Any detector</option><option value="m">Model</option><option value="r">Rule</option><option value="mo">Model only</option></select><select id="fy" aria-label="Year"><option value="all">2020 and 2021</option><option>2020</option><option>2021</option></select><input type="search" id="fq" placeholder="Pair, for example VIA" aria-label="Pair"><span class="cnt" id="cnt"></span></div><div class="card scroll" style="padding:4px 0" id="tbl"></div></div>`;
  $("#fd").value = F.det; $("#fy").value = F.yr; $("#fq").value = F.q;
  $$("[data-o]").forEach(b => b.onclick = () => { F.out = b.dataset.o; list(); }); $("#fd").onchange = e => { F.det = e.target.value; list(); }; $("#fy").onchange = e => { F.yr = e.target.value; list(); }; $("#fq").oninput = e => { F.q = e.target.value; list(); }; list();
}
function list() {
  $$("[data-o]").forEach(b => { b.classList.toggle("on", b.dataset.o === F.out); b.setAttribute("aria-pressed", b.dataset.o === F.out); });
  const K = { t: when, sym: r => r.sym, mx: r => r.mx, u: r => r.trig.u, gain: r => r.gain ?? -1, back: r => back(r) === "–" ? -1 : r.back }[F.sort];
  const R = REC.filter(r => r.sp === "test" && (F.out === "all" || outcome(r) === F.out) && (F.det === "all" || (F.det === "m" ? r.tm != null : F.det === "r" ? r.tr != null : r.tm != null && r.tr == null)) && (F.yr === "all" || r.day.startsWith(F.yr)) && r.sym.toLowerCase().includes(F.q.trim().toLowerCase())).sort((a, b) => (K(a) > K(b) ? 1 : -1) * F.dir);
  $("#cnt").textContent = `${R.length} rows, median peak ${pct(med(R.map(r => r.gain)))}`;
  const H = [["t", "Time (UTC)"], ["sym", "Pair"], ["", "Price"], ["", "Detected by"], ["mx", "Top score"], ["u", "Volume in 1 min"], ["gain", "Peak in 1 h"], ["back", "Given back"], ["", "Outcome"]];
  $("#tbl").innerHTML = R.length ? `<table><thead><tr>${H.map(([k, n], i) => `<th ${i && i < 4 ? 'style="text-align:left"' : ""}>${k ? `<button data-k="${k}" class="${F.sort === k ? "on" : ""}">${n}${F.sort === k ? (F.dir < 0 ? " ↓" : " ↑") : ""}</button>` : n}</th>`).join("")}</tr></thead><tbody>${R.map(r => `<tr class="row" data-id="${r.id}"><td>${day(when(r))} ${hm(when(r))}</td><td style="text-align:left"><button class="lnk">${esc(r.sym)}</button></td><td style="text-align:left">${spark(r.S, r.S.t[0], r.S.t[r.S.t.length - 1] + 1, 96, 22)}</td><td style="text-align:left">${chips(r.tm != null, r.tr != null)}</td><td>${sc(r.mx)}</td><td>${usd(r.trig.u)}</td><td class="${cls(r.gain)}">${pct(r.gain)}</td><td>${back(r)}</td><td><span class="tag ${outcome(r)}">${OUT[outcome(r)]}</span></td></tr>`).join("")}</tbody></table>` : `<p class="none">No alerts match these filters.</p>`;
  $$("#tbl tr.row").forEach(x => x.onclick = () => location.hash = "case-" + x.dataset.id); $$("#tbl th button").forEach(b => b.onclick = () => { if (F.sort === b.dataset.k) F.dir *= -1; else { F.sort = b.dataset.k; F.dir = -1; } list(); });
}

/* ---------- case ---------- */
function drawCase(id) {
  const r = REC[id]; if (!r) { $("#view").innerHTML = `<div class="page"><p>Case not found. <a href="#alerts">Back to alerts</a></p></div>`; return; }
  const o = outcome(r), t = r.trig, S = r.S, same = REC.filter(x => x.sym === r.sym && x.ok && x.id !== r.id), delay = r.tm != null && r.ann != null ? r.tm + 1 - r.ann : null, p0 = r.v10 && r.b10 ? r.v10 / r.b10 : null;
  $("#view").innerHTML = `<div class="page"><p style="margin-bottom:8px"><a href="#alerts">Back to alerts</a></p><h1>${esc(r.sym)}, ${day(when(r))} <span class="tag ${o}" style="font-size:14px;font-weight:400;vertical-align:4px">${OUT[o]}</span></h1><p class="lead">${r.sp === "test" ? "" : "This pump is from before the test period. R4's flow used it to train the model and choose the threshold, so its score is not evidence of accuracy. "}${o === "f" ? (r.sameday ? "The same coin had an announced pump on this day, outside the 40-minute match window." : "No announced pump is listed for this coin on this day.") + ((r.gain ?? 0) >= 10 ? " The price still rose sharply." : "") : `Announced at ${hm(r.ann)} UTC${r.gr ? " by group " + esc(r.gr.replace(/[;|]/g, ", ")) : ""}.`}</p>
  <div class="grid">${[["Peak within 1 hour", pct(r.gain), "against the price 5 minutes before"], ["Time to peak", r.tpk == null ? "–" : r.tpk < 1 ? "< 1 min" : r.tpk + " min", r.ok ? "after the announcement" : "after the alert"], ["Gain given back", back(r), r.back > 100 && r.gain >= 2 ? "one hour later the price was below its start" : "one hour later"], ["Alert timing", delay == null ? (r.tr != null && r.ann != null ? pmin(r.tr + 1 - r.ann) : "–") : pmin(delay), r.ann == null ? "no announcement to compare" : r.tm == null && r.tr == null ? "no alert raised" : "alert against announcement"]].map(([a, b, c]) => `<div class="card s3 stat"><h2>${a}</h2><div class="big">${b}</div><p>${c}</p></div>`).join("")}
  <div class="card s8"><div class="read" id="read" style="padding:0"></div><div id="chart"></div>${chartKey.replace("{thr}", D.thr.toFixed(3))}</div>
  <div class="card s4" style="padding:13px 0"><h2 style="padding:0 14px">Why the detectors reacted</h2><p class="d" style="padding:0 14px;margin:0">Minute ${hm(t.t)} UTC</p>${explain(ruleChecks(t), t.s, { x: t.x.map(v => v ?? NaN), con: t.con })}</div>
  <div class="card s6"><h2>Money in the first 10 minutes</h2><div class="d">Compared with the normal volume for that hour (Gold baseline, previous days)</div>${hbars([{ n: "This event", v: r.v10 || 0, txt: usd(r.v10), c: "var(--ink)" }, { n: "Normal", v: r.b10 || 0, txt: usd(r.b10), c: "var(--rule)" }], { w: 80, vw: 70 })}${p0 ? `<p class="note" style="margin-top:8px">${fmtN(p0)} times the usual volume.</p>` : ""}</div>
  <div class="card s6"><h2>Other pumps of ${esc(r.sym)}</h2><div class="d">${same.length ? same.length + " more in the list" : ""}</div>${same.length ? `<div class="feed" style="max-height:190px"><table>${same.map(x => `<tr class="row" data-id="${x.id}"><td style="padding-left:0"><button class="lnk">${day(x.ann)}</button></td><td>${spark(x.S, x.S.t[0], x.S.t[x.S.t.length - 1] + 1, 80, 20)}</td><td class="${cls(x.gain)}">${pct(x.gain)}</td><td>${chips(x.tm != null, x.tr != null)}</td></tr>`).join("")}</table></div>` : `<p class="note">This coin appears only once in the list.</p>`}</div></div></div>`;
  termChart($("#chart"), $("#read"), S, { from: S.t[0], to: S.t[S.t.length - 1] + 2, ann: r.ann ? [r.ann] : [], thr: D.thr, h: 450, label: `${r.sym} around the event` }); $$("tr.row[data-id]").forEach(x => x.onclick = () => location.hash = "case-" + x.dataset.id);
}
const pmin = d => d <= 0 ? (d === 0 ? "On time" : -d + " min early") : "+" + d + " min";

/* ---------- pump insights ---------- */
function drawInsights() {
  const P = REC.filter(r => r.ok), n = P.length, coins = {}, gr = {}; P.forEach(r => { coins[r.sym] = (coins[r.sym] || 0) + 1; r.gr.split(/[;,|]\s*/).filter(Boolean).forEach(g => (gr[g] ||= []).push(r)); });
  const g = P.map(r => r.gain).filter(v => v != null), fast = P.filter(r => r.tpk != null), late = fast.filter(r => r.tpk <= 1).length / fast.length, half = P.filter(r => r.back != null), top = Object.entries(coins).sort((a, b) => b[1] - a[1]).slice(0, 10), groups = Object.entries(gr).sort((a, b) => b[1].length - a[1].length).slice(0, 8), rep = Object.values(coins).filter(c => c > 1).length, h4 = D.hours.slice(15, 20).reduce((a, b) => a + b, 0) / n;
  const bins = [0, 5, 10, 20, 30, 50, 75, 100, 1e9], bl = ["<5", "5–10", "10–20", "20–30", "30–50", "50–75", "75–100", "100+"], gh = bl.map((_, i) => g.filter(v => v >= (i ? bins[i] : -1e9) && v < bins[i + 1]).length), tb = [0, 1, 2, 3, 5, 10, 30, 61], tl = ["<1", "1", "2", "3–4", "5–9", "10–29", "30+"], th = tl.map((_, i) => fast.filter(r => r.tpk >= tb[i] && r.tpk < tb[i + 1]).length);
  $("#view").innerHTML = `<div class="page"><h1>Pump insights</h1><p class="lead">How ${n} announced pumps on Binance played out between January 2018 and January 2021, measured minute by minute.</p><div class="grid">
  ${[["Typical peak", pct(med(g), 0), "median rise within one hour"], ["Peak within 2 minutes", Math.round(late * 100) + "%", "of pumps, counted from the announcement"], ["Given back in an hour", Math.round(med(half.map(r => r.back))) + "%", "of the rise, median"], ["Volume in 10 minutes", fmtN(med(P.map(r => r.b10 ? r.v10 / r.b10 : null))) + "×", `normal, median ${usd(med(P.map(r => r.v10)))}`]].map(([a, b, c]) => `<div class="card s3 stat"><h2>${a}</h2><div class="big">${b}</div><p>${c}</p></div>`).join("")}
  <div class="card s7"><h2>The rise is over almost as soon as it starts</h2><div class="d">Price change against 5 minutes before the announcement. Line is the median, band is the middle half of pumps.</div><div id="i1"></div></div>
  <div class="card s5"><h2>Buying after the announcement usually loses</h2><div class="d">Median return at minute 30, by the minute you bought. Fees not included.</div><div id="i2"></div></div>
  <div class="card s6"><h2>Few pumps show unusual volume beforehand</h2><div class="d">Share of pumps with volume z-score of 5 or more, each minute</div><div id="i3"></div></div>
  <div class="card s6"><h2>${Math.round(h4 * 100)}% start between 15:00 and 20:00 UTC</h2><div class="d">Pumps by hour of announcement, UTC</div><div id="i4"></div></div>
  <div class="card s6"><h2>How high they go</h2><div class="d">Pumps by peak rise within one hour, %</div><div id="i5"></div></div>
  <div class="card s6"><h2>How long to the peak</h2><div class="d">Pumps by minutes from announcement to highest price</div><div id="i6"></div></div>
  <div class="card s6"><h2>${rep} of ${Object.keys(coins).length} coins were pumped more than once</h2><div class="d">Most targeted pairs, number of pumps</div>${hbars(top.map(([k, v]) => ({ n: k, v, txt: v })), { c: "var(--bar)", w: 90, vw: 30 })}</div>
  <div class="card s6"><h2>Groups behind the pumps</h2><div class="d">Group codes from the public list, with the median peak of their pumps</div><table><thead><tr><th style="padding-left:0">Group</th><th>Pumps</th><th>Median peak</th><th>Active</th></tr></thead>${groups.map(([k, v]) => `<tr><td style="padding-left:0">${esc(k)}</td><td>${v.length}</td><td>${pct(med(v.map(r => r.gain)))}</td><td>${v.map(r => r.day.slice(0, 4)).sort().filter((x, i, a) => !i || i === a.length - 1).filter((x, i, a) => !i || x !== a[0]).join("–")}</td></tr>`).join("")}</table></div></div></div>`;
  const mx = [...Array(91).keys()].map(i => i - 30), xf = v => v > 0 ? "+" + v : v;
  lineChart($("#i1"), { xs: mx, h: 352, xt: [0, 15, 30, 45, 60, 75, 90], xf: v => xf(v) + "m", yf: v => v + "%", y0: Math.min(...D.path[0]) - 1, band: [D.path[0], D.path[2]], series: [{ y: D.path[1], c: "var(--ink)" }], marks: [{ x: 30, t: "Announced" }], label: "Median price path around the announcement", tip: i => `${xf(mx[i])} min\nMedian ${pct(D.path[1][i])}\nMiddle half ${pct(D.path[0][i])} to ${pct(D.path[2][i])}` });
  const em = D.entry[1]; $("#i2").innerHTML = hbars(em.map((v, i) => ({ n: i ? "+" + i + " min" : "First minute", v: Math.abs(v), txt: pct(v), tip: `Bought at the close of minute ${i}\nMedian ${pct(v)}\n${D.entrywin[i]}% of pumps made a profit` })), { c: "var(--down)", w: 90, vw: 56 }) + `<p class="note" style="margin-top:8px">Only ${D.entrywin[0]}% of buyers at the end of the first minute were in profit half an hour later.</p>`;
  const zx = [...Array(91).keys()].map(i => i - 60); lineChart($("#i3"), { xs: zx, xt: [0, 15, 30, 45, 60, 75, 90], xf: v => xf(v) + "m", yf: v => v + "%", y0: 0, y1: 104, series: [{ y: D.ztr, c: "var(--ink)" }], marks: [{ x: 60, t: "Announced", end: true }], label: "Share of pumps with abnormal volume", tip: i => `${xf(zx[i])} min\n${D.ztr[i].toFixed(0)}% of pumps` });
  const one = (id, l, y, t, e) => columns($(id), { labels: l, series: [{ y, c: "var(--bar)" }], every: e, tip: t, label: "Histogram" });
  one("#i4", D.hours.map((_, i) => String(i).padStart(2, "0")), D.hours, i => `${i}:00 to ${i + 1}:00 UTC\n${D.hours[i]} pumps`, 3); one("#i5", bl, gh, i => `${bl[i]}%\n${gh[i]} pumps`); one("#i6", tl, th, i => `${tl[i]} min\n${th[i]} pumps`);
}

/* ---------- model ---------- */
const NM = { logistic_regression: "Logistic regression", isolation_forest: "Isolation Forest", random_forest: "Random forest", random_forest_context: "Random forest + look-back", xgboost: "XGBoost", xgboost_context: "XGBoost + look-back", spark_gbt: "Spark GBT" };
const NS = { logistic_regression: "LogReg", isolation_forest: "IForest", random_forest: "RF", random_forest_context: "RF+LB", xgboost: "XGB", xgboost_context: "XGB+LB", spark_gbt: "Spark GBT" };
function snapshotModel() {
  const m = D.model;
  return { source: "snapshot", name: m.name, version: m.version, model_version: `${m.name}/${m.version}`, aliases: Object.fromEntries(m.aliases.map(a => [a, m.version])), as_of: m.as_of, data: m.data, sha256: m.sha256, gate: m.gate, live_days: m.live_days, best: D.best, results: D.cmp, threshold: D.thr, cooldown: D.cool, tags: {}, description: "" };
}
async function loadModel() {                                   // the version the live detector follows, from cg-api → MLflow
  try {
    const r = await fetch(API + "models/pump"); if (!r.ok) return;
    const j = await r.json(); if (j.status !== "ready" || !j.comparison || !j.decision) return;
    const c = j.comparison;
    MODEL = { source: "live", name: j.name, version: j.version, model_version: j.model_version, aliases: j.aliases, as_of: c.as_of, data: c.data, sha256: c.sha256, gate: c.gate, live_days: c.live_days, best: c.best, results: c.results, threshold: j.decision.threshold, cooldown: j.decision.cooldown_minutes, tags: j.tags || {}, description: j.description || "", created: j.created_ts_us };
    if (route === "model") go();
  } catch (e) { /* no API here: keep the snapshot */ }
}
let gi = null, wx = null;
function drawModel() {
  const m = D.res.model, r = D.res.rule, te = REC.filter(x => x.sp === "test"), P = te.filter(x => x.ok), N = P.length, q = (a, b) => P.filter(x => (x.tm != null) === a && (x.tr != null) === b).length;
  const G = D.grid.filter(g => g[2] > 0); gi ??= G.reduce((b, g, i) => Math.abs(g[0] - D.thr) < Math.abs(G[b][0] - D.thr) ? i : b, 0);
  const cn = [0, 0, 0, 0]; P.forEach(x => ruleChecks(x.trig).forEach((c, i) => cn[i] += c.ok)); const cN = ruleChecks(P[0].trig).map((c, i) => ({ n: c.name + " ≥ " + c.f(c.min).replace("+", ""), v: cn[i], txt: Math.round(cn[i] / N * 100) + "%" }));
  const qs = {}; P.forEach(x => { const k = x.day.slice(0, 4) + " Q" + (1 + Math.floor((+x.day.slice(5, 7) - 1) / 3)); (qs[k] ||= [0, 0, 0]); qs[k][0]++; qs[k][1] += x.tm != null; qs[k][2] += x.tr != null; });
  const Q = Object.keys(qs).sort(), im = D.feat.map((k, i) => ({ n: FEATS[i], v: D.imp[k], c: i < 7 ? "var(--model)" : "var(--bar)" })).sort((a, b) => b.v - a.v), it = im.reduce((a, x) => a + x.v, 0), sh = a => { const t = a.reduce((x, y) => x + y, 0); return a.map(v => v / t * 100); }, bl = D.edges.slice(0, -1).map((e, i) => i === D.edges.length - 2 ? e + "+" : e + "–" + Math.min(1, D.edges[i + 1]));
  const X = MODEL, stale = X.version !== D.model.version, C = Object.entries(X.results).sort((a, b) => b[1].cv.f1 - a[1].cv.f1);
  const tile = (k, v, s) => `<div class="kpi"><span>${k}</span><b>${v}${s ? ` <small>${s}</small>` : ""}</b></div>`;
  const sw = c => `<i style="border-radius:2px;background:${c}"></i>`;
  $("#view").innerHTML = `<div class="page"><div class="mhead"><h1>Model</h1><span class="badge"><b>${esc(X.model_version)}</b></span>${Object.entries(X.aliases).map(([a, v]) => `<span class="badge">${esc(a)} → v${esc(v)}</span>`).join("")}<span class="badge">threshold ${X.threshold.toFixed(3)}</span><span class="badge">cooldown ${X.cooldown} min</span><span class="badge ${X.gate?.passed ? "ok" : "bad"}">gate ${X.gate?.passed ? "passed" : "failed"}</span><span class="badge mut">${X.source === "live" ? "live from MLflow" : "snapshot " + esc(X.as_of)}</span></div>${stale ? `<p class="note warn">Registry now at v${esc(X.version)}; charts show v${esc(D.model.version)}.</p>` : ""}
  <div class="kpis mk">${tile("Pumps caught, model", `${m.detected}/${N}`, Math.round(m.recall * 100) + "%")}${tile("Pumps caught, rule", `${r.detected}/${N}`, Math.round(r.recall * 100) + "%")}${tile("Alerts that were pumps", Math.round(m.precision * 100) + "%", `${m.alerts - m.false_alerts}/${m.alerts}`)}${tile("False alerts per pair-day", m.false_alerts_per_coin_day.toFixed(2), `rule ${r.false_alerts_per_coin_day.toFixed(2)}`)}${tile("Median time to alert", (m.delay ?? 0).toFixed(0) + " min", "after announcement")}</div>
  <div class="grid">
  <div class="card s5"><h2>Model vs rule</h2><div class="d">Test period, ${N} pumps</div><div class="key">${`<span>${sw("var(--model)")}Model</span><span>${sw("var(--rule)")}Rule pump-v1</span>`}</div><div id="m0"></div></div>
  <div class="card s7"><h2>Alert threshold</h2><div class="d">Drag to change</div><div class="sl" style="grid-template-columns:70px 1fr 60px"><label for="thr">Threshold</label><input id="thr" type="range" min="0" max="${G.length - 1}" value="${gi}"><output id="tho"></output></div><div class="facts" id="thf" style="margin:2px 0 6px"></div><div class="key"><span><i class="ln" style="background:var(--model)"></i>Pumps caught</span><span><i class="ln" style="background:var(--up)"></i>Alerts that were pumps</span></div><div id="m1"></div></div>
  <div class="card s7"><h2>Model selection</h2><div class="d">${C.length} candidates trained by ml_retrain_daily · chosen: ${esc(NM[X.best] || X.best)}</div><div class="key"><span>${sw("var(--model)")}Cross-validation F1</span><span>${sw("var(--bar)")}Test: pumps caught</span></div><div id="m4"></div></div>
  <div class="card s5"><h2>Who caught what</h2><div class="d">${N} test pumps</div><div class="quad"><span></span><div class="h">Rule caught</div><div class="h">Rule missed</div><div class="h">Model caught</div><div><b>${q(true, true)}</b><span>both</span></div><div class="hl"><b>${q(true, false)}</b><span>only the model</span></div><div class="h">Model missed</div><div><b>${q(false, true)}</b><span>only the rule</span></div><div><b>${q(false, false)}</b><span>neither</span></div></div></div>
  <div class="card s7"><h2>Score distribution</h2><div class="d">Best score per pump vs per ordinary pair-day</div><div class="key"><span>${sw("var(--model)")}Pumps (${D.hp.reduce((a, b) => a + b)})</span><span>${sw("var(--bar)")}Ordinary days (${D.hc.reduce((a, b) => a + b)})</span></div><div id="m2"></div></div>
  <div class="card s5"><h2>Rule conditions met</h2><div class="d">Share of test pumps</div>${hbars(cN, { c: "var(--rule)", max: N, w: 170, vw: 46 })}</div>
  <div class="card s7"><h2>What the model looks at</h2><div class="d">Share of mean |SHAP| during pumps</div><div class="key" style="padding:0 0 6px"><span>${sw("var(--model)")}This minute</span><span>${sw("var(--bar)")}Hours before</span></div>${hbars(im.slice(0, 10).map(x => ({ ...x, txt: Math.round(x.v / it * 100) + "%" })), { w: 160, vw: 40 })}</div>
  <div class="card s5"><h2>By quarter</h2><div class="d">Share of pumps caught</div><div class="key"><span>${sw("var(--model)")}Model</span><span>${sw("var(--rule)")}Rule</span></div><div id="m3"></div></div>
  <div class="card s7"><h2>Score a minute</h2><div class="filters" style="margin:0 0 6px"><select id="wl" aria-label="Load example"></select></div><div id="wi"></div></div>
  <div class="card s5"><h2>Result</h2><div class="big" id="wo"></div><p class="note" id="wt" style="margin:2px 0 8px"></p><div id="wc" style="margin:0 -14px"></div></div></div></div>`;
  columns($("#m0"), { labels: ["Pumps caught", "Alerts that were pumps"], h: 230, series: [{ y: [m.recall * 100, m.precision * 100], c: "var(--model)" }, { y: [r.recall * 100, r.alerts ? r.precision * 100 : 0], c: "var(--rule)" }], yf: v => v + "%", tip: i => i ? `Model ${m.alerts - m.false_alerts}/${m.alerts}\nRule ${r.alerts - r.false_alerts}/${r.alerts}` : `Model ${m.detected}/${N}\nRule ${r.detected}/${N}`, label: "Model against rule" });
  const th = () => { const g = G[gi]; $("#tho").textContent = g[0].toFixed(3); $("#thf").innerHTML = [["Caught", `${g[1]}/${N}`], ["Alerts", g[2]], ["False", g[3]], ["Per pair-day", (g[3] / D.split.coin_days).toFixed(2)]].map(([a, b]) => `<div><dt>${a}</dt><dd>${b}</dd></div>`).join("") + (Math.abs(g[0] - D.thr) < 1e-4 ? `<div class="mut">Current</div>` : "");
    const near = v => G.reduce((b, g, i) => Math.abs(g[0] - v) < Math.abs(G[b][0] - v) ? i : b, 0);
    lineChart($("#m1"), { xs: G.map(g => g[0]), h: 190, xt: [.5, .8, .9, .95, .98, .99, .999].map(near).filter((v, i, a) => a.indexOf(v) === i), xf: v => v.toFixed(v > .985 ? 3 : 2), yf: v => v + "%", y0: 0, y1: 104, series: [{ y: G.map(g => g[1] / N * 100), c: "var(--model)" }, { y: G.map(g => (g[2] - g[3]) / g[2] * 100), c: "var(--up)" }], marks: [{ x: gi, t: G[gi][0].toFixed(3), end: gi > G.length * .7 }], label: "Pumps caught and alert precision by threshold", tip: i => `Threshold ${G[i][0].toFixed(3)}\nCaught ${G[i][1]} of ${N}\n${G[i][3]} false alerts of ${G[i][2]}` }); };
  $("#thr").oninput = e => { gi = +e.target.value; th(); }; th();
  columns($("#m4"), { labels: C.map(([k]) => (k === X.best ? "✓ " : "") + (NS[k] || k)), h: 230, series: [{ y: C.map(([, v]) => v.cv.f1 * 100), c: "var(--model)" }, { y: C.map(([, v]) => v.test.detected / v.test.events * 100), c: "var(--bar)" }], yf: v => v + "%", tip: i => { const [k, v] = C[i]; return `${NM[k] || k}${k === X.best ? " (chosen)" : ""}\nCV F1 ${v.cv.f1.toFixed(3)}, PR-AUC ${v.cv.pr_auc.toFixed(3)}\nTest ${v.test.detected}/${v.test.events} caught, ${v.test.false_alerts} false\nLive ${v.live_per_day == null ? "–" : v.live_per_day.toFixed(1)} alerts/day`; }, label: "Candidate models" });
  columns($("#m2"), { labels: bl, series: [{ y: sh(D.hp), c: "var(--model)" }, { y: sh(D.hc), c: "var(--bar)" }], yf: v => v + "%", tip: i => `Score ${bl[i]}\n${D.hp[i]} pumps\n${D.hc[i]} ordinary days`, label: "Score distribution" });
  columns($("#m3"), { labels: Q, series: [{ y: Q.map(k => qs[k][1] / qs[k][0] * 100), c: "var(--model)" }, { y: Q.map(k => qs[k][2] / qs[k][0] * 100), c: "var(--rule)" }], yf: v => v + "%", tip: i => `${Q[i]}: ${qs[Q[i]][0]} pumps\nModel ${qs[Q[i]][1]}, rule ${qs[Q[i]][2]}`, label: "Pumps caught by quarter" });
  /* what-if: the 7 inputs of the minute and the 4 strongest look-back inputs */
  const quiet = [0.05, -0.2, .5, Math.log1p(8), Math.log1p(.8), .15, 0, 0, 0, 0, 0, 0, Math.log1p(.9), -.4, 1, 1.2, 2, 0];
  const ex = [["A quiet minute", quiet], ...P.filter(x => x.tm != null && x.tr != null).slice(0, 4).map(x => [`${x.sym}, ${day(x.ann)}: both caught it`, x.trig.x]), ...P.filter(x => x.tm != null && x.tr == null && (x.gain ?? 0) > 20).slice(0, 4).map(x => [`${x.sym}, ${day(x.ann)}: only the model`, x.trig.x]), ...P.filter(x => x.tm == null && x.tr == null).slice(0, 2).map(x => [`${x.sym}, ${day(x.ann)}: missed`, x.trig.x])];
  const U = [[0, -30, 80], [1, -2, 300], [2, 0, 1], [3, 0, 9], [4, 0, 8], [5, 0, 100], [6, -30, 30], [12, 0, 8], [8, -30, 80], [15, -2, 300], [13, -60, 80]];
  wx ??= [...ex[Math.min(5, ex.length - 1)][1]].map(v => v ?? NaN); $("#wl").innerHTML = `<option value="">Load an example</option>` + ex.map((e, i) => `<option value="${i}">${esc(e[0])}</option>`).join("");
  $("#wi").innerHTML = U.map(([f, lo, hi], j) => `${j === 7 ? `<p class="sub" style="margin:8px 0 2px">Hours before</p>` : ""}<div class="sl"><label for="w${f}">${FEATS[f]}</label><input type="range" id="w${f}" min="${lo}" max="${hi}" step="any"><output></output></div>`).join("");
  const run = () => { U.forEach(([f]) => { const e = $("#w" + f); e.value = isFinite(wx[f]) ? wx[f] : 0; e.nextElementSibling.textContent = fx(f, wx[f]); }); const s = score(wx.map(num)), c = ruleChecks({ p: wx[0], z: wx[1], k: wx[2], n: Math.round(Math.expm1(wx[3])) }), ok = c.every(x => x.ok); $("#wo").innerHTML = sc(s) + ` <small>${s >= D.thr ? "Model alert" : "No model alert"}</small>`; $("#wt").textContent = `Rule: ${c.filter(x => x.ok).length}/4 conditions${ok ? ", alert" : ""}`; $("#wc").innerHTML = conds(c); };
  U.forEach(([f]) => $("#w" + f).oninput = e => { wx[f] = +e.target.value; run(); }); $("#wl").onchange = e => { if (e.target.value !== "") { wx = [...ex[+e.target.value][1]].map(v => v ?? NaN); run(); } }; run();
}

/* ---------- boot ---------- */
function go() {
  const h = location.hash.replace("#", "") || "monitor", c = h.match(/^case-(\d+)$/); route = c ? "case" : ["monitor", "alerts", "insights", "model"].includes(h) ? h : "monitor"; tip.hidden = true; delete tip.dataset.x;
  $$(".tabs a").forEach(a => { const on = a.dataset.n === (c ? "alerts" : route); a.classList.toggle("on", on); on ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current"); });
  if (route !== "monitor") { play(false); $("#src").textContent = route === "model" ? `${MODEL.model_version} · ${MODEL.source === "live" ? "live from MLflow" : "snapshot " + MODEL.as_of}` : "Historical Binance data, 2018 to 2021, UTC"; }
  c ? drawCase(+c[1]) : { monitor: drawMonitor, alerts: drawAlerts, insights: drawInsights, model: drawModel }[route](); scrollTo(0, 0);
}
async function boot() {
  try {
    const b = Uint8Array.from(atob($("#data").textContent.trim()), c => c.charCodeAt(0));
    D = JSON.parse(await new Response(new Blob([b]).stream().pipeThrough(new DecompressionStream("gzip"))).text());
  } catch (e) { $("#view").innerHTML = `<p class="none">This page needs a recent version of Chrome, Edge, Firefox or Safari.</p>`; return; }
  score = makeScorer(D.tree, D.base); shap = makeExplainer(D.tree, D.feat.length); COOL = D.cool; MODEL = snapshotModel(); REC = D.recs; REC.forEach(r => { r.S = decode(r.bars); r.bars = null; });
  SESS = D.sess.map(s => { const S = Object.fromEntries(Object.entries(s.sy).map(([k, e]) => [k, decode(e)])); return { ...s, sy: null, S, hits: Object.entries(S).flatMap(([k, x]) => alertsOf(k, x).flatMap(a => a.hits.map(i => ({ sym: k, i, t: x.t[i] })))).sort((a, b) => a.t - b.t) }; });
  loadModel(); setSession(0); addEventListener("hashchange", go); let rz; addEventListener("resize", () => { clearTimeout(rz); rz = setTimeout(() => route === "monitor" ? tick() : go(), 150); }); go();
  const t = new URLSearchParams(location.search).get("t");                 // ?t=6 opens the first session 6 minutes after the pump
  if (route === "monitor") { if (t) { markSeen(M.pos); M.pos = SESS[0].ann[0][1] + +t; onStep(); tick(); } else if (!matchMedia("(prefers-reduced-motion:reduce)").matches) play(true); }
}
boot();
