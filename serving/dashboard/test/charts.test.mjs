import test from "node:test";
import assert from "node:assert/strict";
import { priceChart, alertRiskChart, assetSummary, volumeHeatmap } from "../charts.js";

const MINUTE = 60e6;
const feature = (minute, extra = {}) => ({window_start_ts_us: minute * MINUTE, close: 2, volume_usd: 100, volume_z: 0, ...extra});

test("compact price chart preserves real USD volume, observed zero z and missing baselines", () => {
  const {svg, points} = priceChart([feature(0), feature(1, {volume_z: null}), feature(2, {volume_z: -2})], [], {x0: 0, x1: 3 * MINUTE});
  assert.equal(points.length, 3);
  assert.equal((svg.match(/class="volume-usd"/g) ?? []).length, 3);
  assert.equal((svg.match(/class="z-pos"/g) ?? []).length, 1);
  assert.equal((svg.match(/class="z-neg"/g) ?? []).length, 1);
  assert.ok(!/NaN|Infinity/.test(svg));
});

test("price gaps break the path and out-of-range features do not distort its scale", () => {
  const {svg, points} = priceChart([feature(4), feature(0), feature(20, {close: 999999})], [], {x0: 0, x1: 5 * MINUTE});
  assert.deepEqual(points.map(p => p.t), [0, 4 * MINUTE]);
  const path = svg.match(/class="line-live" d="([^"]*)"/)[1];
  assert.equal((path.match(/M/g) ?? []).length, 2);
  assert.ok(!path.includes("L"));
  assert.equal(priceChart([], [], {x0: 0, x1: MINUTE}).points.length, 0);
});

test("all missing volume and z stay explicitly unavailable", () => {
  const {svg} = priceChart([feature(0, {volume_usd: null, volume_z: null})], [], {x0: 0, x1: MINUTE});
  assert.match(svg, /Volume USD —/);
  assert.match(svg, /z-score —/);
  assert.ok(!svg.includes('class="volume-usd"'));
});

test("combined alert and risk chart keeps missing risk as a gap", () => {
  const buckets = [0, null, .8].map((avgRisk, i) => ({t: i * MINUTE, low: 1, total: 1, avgRisk}));
  const svg = alertRiskChart(buckets, {fromUs: 0, toUs: 3 * MINUTE});
  assert.match(svg, /left.*right/);
  const path = svg.match(/class="line-live" d="([^"]*)"/)[1];
  assert.equal((path.match(/M/g) ?? []).length, 2);
  assert.ok(!/NaN|Infinity/.test(svg));
});

test("top assets keep venues separate instead of assigning combined counts to the first venue", () => {
  const rows = assetSummary([
    {symbol: "ABC-BTC", exchange: "binance", risk_score: .7},
    {symbol: "ABC-BTC", exchange: "okx", risk_score: .8},
    {symbol: "ABC-BTC", exchange: "binance", risk_score: .9},
  ]);
  assert.deepEqual(rows.map(r => [r.exchange, r.count, r.maxRisk]), [["binance", 2, .9], ["okx", 1, .8]]);
});

test("hourly matrix distinguishes zero from missing and escapes labels", () => {
  const svg = volumeHeatmap([{symbol: "<ABC>", exchange: "binance", hour: "2020-11-03T01:00:00Z", volume_z: 0, windows: 2}]);
  assert.match(svg, /&lt;ABC&gt;/);
  assert.equal((svg.match(/class="matrix-missing"/g) ?? []).length, 23);
  assert.match(svg, />0.0<\/td>/);
  assert.match(svg, /2020-11-03/);
});
