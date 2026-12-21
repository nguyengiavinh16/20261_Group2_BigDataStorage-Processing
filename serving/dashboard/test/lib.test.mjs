import { test } from "node:test";
import assert from "node:assert/strict";
import * as L from "../lib.js";
import { createDemo, makeAlert, makeFeatures, mulberry32, DEMO_WALLETS } from "../demo.js";

const MIN = 60_000_000;
const NOW = 1_794_812_400_000_000;

const alert = (over = {}) => ({
  alert_id: "a-1",
  case_id: "ABC-USDT:binance:1",
  alert_type: "PUMP_SUSPECTED",
  symbol: "ABC-USDT",
  exchange: "binance",
  window_start_ts_us: NOW - 2 * MIN,
  window_end_ts_us: NOW - MIN,
  detected_at_ts_us: NOW - MIN,
  risk_score: 0.8,
  severity: "high",
  reasons: [{ code: "VOLUME_Z_HIGH", value: 14.2, threshold: 5 }],
  ...over,
});

test("group matching pump windows by run and case without hiding dumps", () => {
  const newest = alert({ alert_id: "now" });
  const peak = alert({ alert_id: "peak", risk_score: 0.95, severity: "critical" });
  const other = alert({ alert_id: "other", replay_run_id: "r2" });
  const dump = alert({ alert_id: "dump", alert_type: "DUMP_PHASE" });
  const noCase = alert({ case_id: null });
  const input = [newest, dump, peak, other, noCase, noCase];
  const rows = L.groupFeedAlerts(input);
  assert.deepEqual(rows.map(({ alert, count }) => [alert.alert_id, count]),
    [["peak", 2], ["dump", 1], ["other", 1], ["a-1", 1], ["a-1", 1]]);
  assert.equal(input[0], newest);
  assert.equal(L.groupFeedAlerts([newest, alert()])[0].alert, newest);
});

test("only the first critical pump per run and case toasts, dumps remain visible", () => {
  const notify = L.createToastFilter(3);
  const pump = alert({ severity: "critical" });
  assert.equal(notify(alert()), false);
  assert.equal(notify(pump), true);
  assert.equal(notify({ ...pump, alert_id: "a-2", replay_run_id: null }), false);
  assert.equal(notify({ ...pump, alert_type: "DUMP_PHASE" }), true);
  assert.equal(notify({ ...pump, case_id: "ABC-USDT:binance:2" }), true);
  assert.equal(notify({ ...pump, replay_run_id: "r1" }), true);
  assert.equal(notify({ ...pump, replay_run_id: "r1", alert_id: "a-3" }), false);
  assert.equal(notify({ ...pump, replay_run_id: "r2" }), true);
  assert.equal(notify(pump), true); // oldest key evicted
});

test("esc neutralises HTML in upstream text", () => {
  assert.equal(L.esc('<img src=x onerror="a">&'), "&lt;img src=x onerror=&quot;a&quot;&gt;&amp;");
  assert.equal(L.esc(null), "");
});

test("severity thresholds match alert.v1 (low<0.5, medium<0.7, high<0.9, critical>=0.9)", () => {
  assert.equal(L.severityFromScore(0.49), "low");
  assert.equal(L.severityFromScore(0.5), "medium");
  assert.equal(L.severityFromScore(0.7), "high");
  assert.equal(L.severityFromScore(0.9), "critical");
});

test("labels fall back to readable text for unknown codes", () => {
  assert.equal(L.reasonLabel("VOLUME_Z_HIGH"), "Khối lượng vượt nền");
  assert.equal(L.reasonLabel("SOME_NEW_CODE"), "some new code");
  assert.equal(L.alertTypeLabel("FUTURE_TYPE"), "FUTURE_TYPE");
  assert.equal(L.sourceLabel("ofac"), "OFAC SDN");
});

test("USD, percent and score formatting", () => {
  assert.equal(L.fmtUsd(612000), "$612.0K");
  assert.equal(L.fmtUsd(1_230_000), "$1.23M");
  assert.equal(L.fmtUsd(null), "—");
  assert.equal(L.fmtPct(64.12), "+64.12%");
  assert.equal(L.fmtPct(-10), "-10.00%");
  assert.equal(L.fmtScore(0.926), "0.93");
  assert.equal(L.shortAddress("0x7f3a000000000000000000000000000000000001"), "0x7f3a…0001");
});

test("relative time reads naturally", () => {
  assert.equal(L.fmtAgo(NOW - 3_000_000, NOW), "vừa xong");
  assert.equal(L.fmtAgo(NOW - 45 * 1_000_000, NOW), "45 giây trước");
  assert.equal(L.fmtAgo(NOW - 90 * 1_000_000, NOW), "1 phút trước");
  assert.equal(L.fmtAgo(NOW - 5 * MIN, NOW), "5 phút trước");
  assert.equal(L.fmtAgo(NOW - 3 * 60 * MIN, NOW), "3 giờ trước");
});

test("ring geometry: offset is zero at score 1 and full circumference at 0", () => {
  const full = L.ringGeometry(1);
  assert.ok(Math.abs(full.offset) < 1e-9);
  const empty = L.ringGeometry(0);
  assert.ok(Math.abs(empty.offset - empty.circumference) < 1e-9);
  assert.ok(Math.abs(L.ringGeometry(2).offset) < 1e-9, "scores above 1 are clamped");
});

test("timeline position covers the last hour and rejects older events", () => {
  assert.equal(L.timelineX(NOW - 60 * MIN, NOW, 60 * MIN, 600), 0);
  assert.equal(L.timelineX(NOW, NOW, 60 * MIN, 600), 600);
  assert.equal(L.timelineX(NOW - 61 * MIN, NOW, 60 * MIN, 600), null);
});

test("mergeAlert dedupes by alert_id and keeps newest first", () => {
  let list = [];
  list = L.mergeAlert(list, alert({ alert_id: "old", detected_at_ts_us: NOW - 5 * MIN }));
  list = L.mergeAlert(list, alert({ alert_id: "new", detected_at_ts_us: NOW }));
  list = L.mergeAlert(list, alert({ alert_id: "new", detected_at_ts_us: NOW, risk_score: 0.95 }));
  assert.deepEqual(list.map((a) => a.alert_id), ["new", "old"]);
  assert.equal(list[0].risk_score, 0.95);
});

test("mergeAlert caps list length", () => {
  let list = [];
  for (let i = 0; i < 10; i++) list = L.mergeAlert(list, alert({ alert_id: `x${i}`, detected_at_ts_us: NOW + i }), 4);
  assert.equal(list.length, 4);
  assert.equal(list[0].alert_id, "x9");
});

test("matchesFilter: severity floor, type, and symbol substring", () => {
  const a = alert({ severity: "high", alert_type: "PUMP_SUSPECTED", symbol: "ABC-USDT" });
  assert.equal(L.matchesFilter(a, { minSeverity: "low" }), true);
  assert.equal(L.matchesFilter(a, { minSeverity: "critical" }), false);
  assert.equal(L.matchesFilter(a, { type: "DUMP_PHASE" }), false);
  assert.equal(L.matchesFilter(a, { symbol: " abc " }), true);
  assert.equal(L.matchesFilter(a, { symbol: "XYZ" }), false);
});

test("feedSummary counts the last hour only", () => {
  const list = [
    alert({ alert_id: "1", detected_at_ts_us: NOW - 10 * MIN, severity: "critical", symbol: "A-USDT", case_id: "c1" }),
    alert({ alert_id: "2", detected_at_ts_us: NOW - 2 * 60 * MIN, severity: "critical", symbol: "B-USDT", case_id: "c2" }),
    alert({ alert_id: "3", detected_at_ts_us: NOW - 5 * MIN, severity: "low", symbol: "A-USDT", case_id: "c1" }),
  ];
  assert.deepEqual(L.feedSummary(list, NOW), {
    alertsLastHour: 2,
    criticalLastHour: 1,
    symbolsLastHour: 1,
    casesTouched: 2,
  });
});

test("groupReasons aggregates count, max value and threshold per code", () => {
  const groups = L.groupReasons([
    alert({ reasons: [{ code: "PRICE_SPIKE", value: 20, threshold: 15 }] }),
    alert({ reasons: [{ code: "PRICE_SPIKE", value: 64.1, threshold: 15 }, { code: "VOLUME_Z_HIGH", value: 5.5, threshold: 5 }] }),
  ]);
  assert.equal(groups[0].code, "PRICE_SPIKE");
  assert.equal(groups[0].count, 2);
  assert.equal(groups[0].value, 64.1);
  assert.equal(groups[1].count, 1);
});

test("deriveCases groups by case_id and tracks max risk and window span", () => {
  const cases = L.deriveCases([
    alert({ alert_id: "1", case_id: "k", risk_score: 0.6, window_start_ts_us: NOW }),
    alert({ alert_id: "2", case_id: "k", risk_score: 0.95, window_start_ts_us: NOW + 4 * MIN, alert_type: "DUMP_PHASE" }),
    alert({ alert_id: "3", case_id: "other", risk_score: 0.5, window_start_ts_us: NOW + 9 * MIN }),
  ]);
  assert.equal(cases.length, 2);
  const k = cases.find((c) => c.case_id === "k");
  assert.equal(k.alert_count, 2);
  assert.equal(k.max_risk, 0.95);
  assert.equal(k.first_alert_ts_us, NOW);
  assert.equal(k.last_alert_ts_us, NOW + 4 * MIN);
  assert.deepEqual(k.alert_types.sort(), ["DUMP_PHASE", "PUMP_SUSPECTED"]);
});

test("buildChart: points stay inside the plot and bars match volume", () => {
  const feats = [0, 1, 2, 3].map((i) => ({
    window_start_ts_us: NOW + i * MIN,
    open: 1, high: 1 + i, low: 1 - i / 10, close: 1 + i / 2,
    volume_usd: 100 * (i + 1), taker_buy_ratio: i % 2 ? 0.9 : 0.2,
  }));
  const g = L.buildChart(feats, { width: 800, height: 300, x0: NOW, x1: NOW + 4 * MIN });
  assert.equal(g.points.length, 4);
  for (const p of g.points) {
    assert.ok(p.x >= g.plot.left && p.x <= g.plot.right, "x inside plot");
    assert.ok(p.y >= g.plot.top - 1 && p.y <= g.plot.priceBottom + 1, "y inside plot");
  }
  assert.ok(g.line.startsWith("M"));
  assert.ok(g.area.endsWith("Z"));
  const tallest = g.bars[3];
  assert.ok(tallest.h > g.bars[0].h, "bigger volume, taller bar");
  assert.equal(g.bars[1].buy, true);
  assert.equal(g.bars[0].buy, false);
});

test("buildChart with no features returns empty paths", () => {
  const g = L.buildChart([], { width: 800, height: 300, x0: NOW, x1: NOW + MIN });
  assert.equal(g.line, "");
  assert.equal(g.area, "");
  assert.equal(g.bars.length, 0);
});

test("nearestPoint finds the closest timestamp", () => {
  const pts = [{ t: 0 }, { t: 60 }, { t: 120 }];
  assert.equal(L.nearestPoint(pts, 70).t, 60);
  assert.equal(L.nearestPoint([], 5), null);
});

// ---------- demo data must be valid sample data ----------

test("demo alerts follow alert.v1 rules", () => {
  const rng = mulberry32(7);
  for (let i = 0; i < 200; i++) {
    const a = makeAlert(rng, NOW, () => `${"ABC-USDT"}:binance:${NOW}`);
    assert.match(a.alert_id, /^[0-9a-f-]{36}$/);
    assert.equal(a.severity, L.severityFromScore(a.risk_score), "severity matches score");
    assert.equal(a.window_end_ts_us - a.window_start_ts_us, MIN);
    assert.ok(a.reasons.length >= 1, "every alert has reasons");
    assert.match(a.symbol, /^[A-Z0-9]{2,15}-[A-Z0-9]{2,10}$/);
    assert.ok(a.risk_score >= 0 && a.risk_score <= 1);
  }
});

test("demo features are contiguous minutes and spike on alert windows", () => {
  const start = NOW;
  const rows = makeFeatures("ABC-USDT", "binance", start, start + 10 * MIN, [start + 5 * MIN]);
  assert.equal(rows.length, 11);
  for (let i = 1; i < rows.length; i++) {
    assert.equal(rows[i].window_start_ts_us - rows[i - 1].window_start_ts_us, MIN);
  }
  const spike = rows.find((r) => r.window_start_ts_us === start + 5 * MIN);
  const calm = rows.find((r) => r.window_start_ts_us === start);
  assert.ok(spike.volume_usd > calm.volume_usd * 5, "spike minute has much more volume");
  assert.ok(spike.high >= spike.low);
});

test("demo route: alerts, cases, case detail, features, wallets", () => {
  const demo = createDemo(42, 12, NOW);
  const feed = demo.route("/alerts?limit=5");
  assert.equal(feed.items.length, 5);
  assert.ok(feed.items[0].detected_at_ts_us >= feed.items[4].detected_at_ts_us);

  const cases = demo.route("/cases").items;
  assert.ok(cases.length >= 1);
  const detail = demo.route(`/cases/${encodeURIComponent(cases[0].case_id)}`);
  assert.equal(detail.case.case_id, cases[0].case_id);
  assert.ok(detail.alerts.length >= 1);
  assert.ok(detail.features.length >= 1);
  assert.ok(detail.features[0].window_start_ts_us >= detail.context.from_ts_us);

  const risky = demo.route("/wallets/0x7f3a000000000000000000000000000000000001/risk");
  assert.equal(risky.risk_score, DEMO_WALLETS["0x7f3a000000000000000000000000000000000001"].risk_score);

  assert.throws(() => demo.route("/wallets/0xnothex/risk"), (e) => e.status === 422);
  assert.throws(() => demo.route("/wallets/0x" + "2".repeat(40) + "/risk"), (e) => e.status === 404);
  assert.throws(() => demo.route("/cases/nope"), (e) => e.status === 404);
});

test("demo tick adds a live alert at the top of the feed", () => {
  const demo = createDemo(3, 4, NOW);
  const before = demo.alerts.length;
  const a = demo.tick(NOW + MIN);
  assert.equal(demo.alerts.length, before + 1);
  assert.equal(demo.alerts[0].alert_id, a.alert_id);
});
