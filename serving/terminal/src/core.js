/* Pure logic: decode bars, score R4's XGBoost trees (cg-pump-model-gold), apply pump-v1, turn flagged minutes into alerts. */
const RULE = { z: 5, p: 15, k: 0.75, n: 20 };           // config/base.yaml detector.pump_rule (pump-v1)
let COOL = 60;                                           // minutes: after an alert the pair stays silent (decision.json)
const LOOK = 360;                                        // minutes of history the look-back inputs need
const FEATS = ["1m price change", "Volume z-score", "Buy share", "Trade count", "Volume vs normal", "High-low range", "Close vs VWAP",
  "Return 5 min", "Return 15 min", "Return 60 min", "Volume vs last hour", "Trades vs last hour", "5-min volume vs normal", "Close vs 1h high",
  "Active minutes, 1h", "Max z-score, prev 1h", "Max z-score, prev 6h", "Trade size vs last hour"];
const fr = Math.fround;
function makeScorer(tree, base = 0) {
  return x => {                                          // x: features in decision.json order, NaN = missing
    let m = 0;
    for (const [L, R, F, C, D] of tree) {
      let i = 0;
      while (L[i] !== -1) { const v = fr(x[F[i]]); i = Number.isNaN(v) ? (D[i] ? L[i] : R[i]) : v < C[i] ? L[i] : R[i]; }
      m = fr(m + C[i]);
    }
    return 1 / (1 + Math.exp(-(m + base)));
  };
}
const num = v => v == null || !isFinite(v) ? NaN : v;
function makeExplainer(tree, nf) {                       // exact path-dependent SHAP values, as XGBoost pred_contribs
  const fact = [1]; for (let i = 1; i <= 20; i++) fact[i] = fact[i - 1] * i;
  const T = tree.map(([L, R, F, C, D, H]) => ({ L, R, F, C, D, H, U: [...new Set(F.filter((_, i) => L[i] !== -1))] }));
  return x => {
    const phi = new Array(nf).fill(0);
    for (const t of T) {
      const k = t.U.length, V = new Float64Array(1 << k), pos = Object.fromEntries(t.U.map((f, i) => [f, i]));
      const go = (i, m) => {
        if (t.L[i] === -1) return t.C[i];
        if (m >> pos[t.F[i]] & 1) { const v = fr(x[t.F[i]]); return go(Number.isNaN(v) ? (t.D[i] ? t.L[i] : t.R[i]) : v < t.C[i] ? t.L[i] : t.R[i], m); }
        return (t.H[t.L[i]] * go(t.L[i], m) + t.H[t.R[i]] * go(t.R[i], m)) / t.H[i];
      };
      for (let m = 0; m < V.length; m++) V[m] = go(0, m);
      for (let m = 0; m < V.length; m++) { let n = 0; for (let b = m; b; b &= b - 1) n++; const w = fact[n] * fact[k - n - 1] / fact[k]; for (let j = 0; j < k; j++) if (!(m >> j & 1)) phi[t.U[j]] += w * (V[m | 1 << j] - V[m]); }
    }
    return phi;
  };
}
const rowAt = (S, i) => ({ o: S.o[i], h: S.h[i], l: S.l[i], c: S.c[i], u: S.u[i], b: S.b[i], n: S.n[i], k: S.k[i], z: S.z[i], vwap: S.w[i] == null ? null : S.c[i] * (1 + S.w[i] / 1e6) });
function featureVector(r) {                              // same formulas as cg_ml.training.dataset.build_features
  const o = r.o > 0 ? r.o : NaN, w = r.vwap > 0 ? r.vwap : NaN, b = r.b > 0 ? r.b : NaN;
  return [num((r.c / o - 1) * 100), num(r.z), num(r.k), Math.log1p(r.n), Math.log1p(r.u / b), (r.h - r.l) / o * 100, (r.c - w) / w * 100];
}
const ctxAt = (S, i) => S.x ? S.x.map(a => a[i] == null ? NaN : a[i]) : new Array(11).fill(NaN);
const fullVector = (S, i) => [...featureVector(rowAt(S, i)), ...ctxAt(S, i)];
/* look-back inputs of the last row: mirror of cg_ml.scoring.context_vector (= cg_batch.pump_model.context_features).
   rows: [t (minutes), volume_usd, trade_count, close, high, volume_z], sorted, current last; from: first minute known. */
function contextVector(rows, from, baseline) {
  const n = rows.length, here = n - 1, ts = rows.map(r => r[0]), t = ts[here], [, vol, trades, close] = rows[here];
  const left = v => { let lo = 0, hi = n; while (lo < hi) { const m = (lo + hi) >> 1; if (ts[m] < v) lo = m + 1; else hi = m; } return lo; };
  const right = v => { let lo = 0, hi = n; while (lo < hi) { const m = (lo + hi) >> 1; if (ts[m] <= v) lo = m + 1; else hi = m; } return lo; };
  const runFirst = left(from), loaded = m => t - m >= from, first = m => Math.max(left(t - m), runFirst), nan = v => v == null || Number.isNaN(v);
  const prevMax = (c, m) => { if (!loaded(m)) return NaN; let best = NaN; for (let i = left(t - m); i < here; i++) { const v = rows[i][c]; if (!nan(v) && !(v <= best)) best = v; } return best; };
  const l1p = v => nan(v) || v < -1 ? NaN : v === -1 ? -Infinity : Math.log1p(v), ratio = (a, b) => nan(a) || nan(b) ? NaN : b === 0 ? (a === 0 ? NaN : Math.sign(a) * Infinity) : a / b;
  const out = [];
  for (const m of [5, 15, 60]) { const then = right(t - m) - 1; out.push(loaded(m) && then >= runFirst ? (close / rows[then][3] - 1) * 100 : NaN); }
  const hour = first(60), five = first(4), before = rows.slice(hour, here), known = loaded(60) && !before.some(r => nan(r[1]));
  const mv = before.reduce((a, r) => a + (nan(r[1]) ? 0 : r[1]), 0) / 60, mt = before.reduce((a, r) => a + (nan(r[2]) ? NaN : r[2]), 0) / 60, last5 = rows.slice(five, here + 1);
  const b = baseline == null ? NaN : baseline;
  out.push(known ? l1p(vol) - l1p(mv) : NaN, loaded(60) ? l1p(trades) - l1p(mt) : NaN,
    loaded(4) && !last5.some(r => nan(r[1])) && b > 0 ? l1p(last5.reduce((a, r) => a + r[1], 0) / (5 * b)) : NaN,
    (close / prevMax(4, 60) - 1) * 100, loaded(60) ? (here - hour) / 60 : NaN, prevMax(5, 60), prevMax(5, 360),
    known && mt > 0 ? l1p(ratio(vol, trades)) - l1p(ratio(mv, mt)) : NaN);
  return out;                                            // CONTEXT_FEATURES order
}
function decode(e) {
  const N = e.c.length, S = { t: [], o: [], h: [], l: [], c: [], u: e.u, b: [], n: e.n, k: e.k.map(v => v == null ? null : v / 1000), z: e.z.map(v => v == null ? null : v / 10), s: e.s.map(v => v == null ? null : v / 1e5), w: e.w, R: new Set(e.R), M: new Set(e.M), q: e.q, x: e.x ? e.x.map(a => a.map(v => v == null ? null : v / 1000)) : null };
  let pc = 0, b = 0, t = e.t0;
  for (let i = 0; i < N; i++) {
    const c = pc + e.c[i], o = pc + e.o[i], h = Math.max(o, c) + e.h[i], l = Math.min(o, c) - e.l[i];
    b += e.b[i]; if (i) t += e.dt ? e.dt[i - 1] : 1;
    S.t.push(t); S.o.push(o / e.q); S.h.push(h / e.q); S.l.push(l / e.q); S.c.push(c / e.q); S.b.push(b); pc = c;
  }
  return S;
}
/* cg-api /symbols/{s}/features (exchange=binance) -> the same shape, scored in the page with the look-back.
   alerts: cg-api /alerts of this pair (what the live detector raised); model ones use rule_version pump-model-v1. */
function fromApi(items, score, thr, alerts = []) {
  const f = items.filter(x => x.close != null && x.is_complete !== false && x.window_seconds !== 300).sort((a, b) => a.window_start_ts_us - b.window_start_ts_us);
  const S = { t: [], o: [], h: [], l: [], c: [], u: [], b: [], n: [], k: [], z: [], s: [], w: [], R: new Set(), M: new Set(), q: 100, x: Array.from({ length: 11 }, () => []), warm: null, live: true };
  const hist = [], from = f.length ? Math.round(f[0].window_start_ts_us / 6e7) : 0;
  f.forEach((x, i) => {
    const r = { o: x.open, h: x.high, l: x.low, c: x.close, vwap: x.vwap, u: x.volume_usd || 0, b: x.baseline_volume_usd, n: x.trade_count || 0, k: x.taker_buy_ratio, z: x.volume_z };
    const t = Math.round(x.window_start_ts_us / 6e7);
    S.t.push(t); for (const k of ["o", "h", "l", "c", "u", "n", "k", "z"]) S[k].push(r[k] ?? null);
    S.b.push(r.b || 0); S.w.push(r.vwap ? (r.vwap / r.c - 1) * 1e6 : null);
    hist.push([t, num(x.volume_usd), num(x.trade_count), num(x.close), num(x.high), num(x.volume_z)]);
    const ctx = contextVector(hist, from, x.baseline_volume_usd); ctx.forEach((v, j) => S.x[j].push(Number.isNaN(v) ? null : v));
    S.s.push(r.z == null ? null : score([...featureVector(r), ...ctx]));
    if (t - from >= LOOK && S.warm == null) S.warm = t;
  });
  for (const a of alerts) {                              // the detector's own decisions, not recomputed here
    const i = at(S, Math.round(a.window_start_ts_us / 6e7)); if (i < 0 || S.t[i] !== Math.round(a.window_start_ts_us / 6e7)) continue;
    (a.rule_version || "").startsWith("pump-model") ? S.M.add(i) : S.R.add(i);
  }
  return S;
}
const ruleChecks = v => [
  { name: "Volume z-score", v: v.z, min: RULE.z, ok: v.z != null && v.z >= RULE.z, f: x => x.toFixed(1), max: 20 },
  { name: "1m price change", v: v.p, min: RULE.p, ok: v.p != null && v.p >= RULE.p, f: x => (x > 0 ? "+" : "") + x.toFixed(1) + "%", max: 40 },
  { name: "Buy share", v: v.k, min: RULE.k, ok: v.k != null && v.k >= RULE.k, f: x => (x * 100).toFixed(0) + "%", max: 1 },
  { name: "Trades", v: v.n, min: RULE.n, ok: v.n >= RULE.n, f: x => fmtN(x), max: 80 }];
const fmtN = x => x >= 1e4 ? (x / 1e3).toFixed(0) + "K" : Math.round(x).toLocaleString("en-US");
function alertsOf(sym, S, upto = Infinity) {             // model + rule alert minutes; one alert per cooldown window
  const idx = [...new Set([...S.M, ...S.R])].sort((a, b) => a - b), out = [];
  for (const i of idx) {
    const t = S.t[i]; if (t + 1 > upto) break;
    let a = out[out.length - 1]; const old = a && t - a.t < COOL;
    if (!old) out.push(a = { sym, t, last: t, pk: i, mins: 0, s: 0, tm: null, tr: null, hits: [] });
    if (!old || (S.R.has(i) && a.tr == null) || (S.M.has(i) && a.tm == null)) a.hits.push(i);   // notify again when the other detector joins
    a.last = t; a.mins++; a.s = Math.max(a.s, S.s[i] ?? 0);
    if (S.h[i] / S.o[i] > S.h[a.pk] / S.o[a.pk]) a.pk = i;                                       // strongest minute so far
    if (S.M.has(i) && a.tm == null) a.tm = t;
    if (S.R.has(i) && a.tr == null) a.tr = t;
  }
  return out;
}
const at = (S, t) => { let lo = 0, hi = S.t.length - 1, r = -1; while (lo <= hi) { const m = (lo + hi) >> 1; if (S.t[m] <= t) { r = m; lo = m + 1; } else hi = m - 1; } return r; };
if (typeof module !== "undefined") module.exports = { makeScorer, makeExplainer, rowAt, featureVector, fullVector, contextVector, decode, fromApi, alertsOf, ruleChecks, at, setCool: v => COOL = v };
