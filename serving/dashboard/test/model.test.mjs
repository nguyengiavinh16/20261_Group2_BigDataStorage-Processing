import test from "node:test";
import assert from "node:assert/strict";
import { probabilityBins, seriesChart, scorePanels, trainingPanels } from "../model.js";

test("probability bins cover boundaries without inventing scores", () => {
  const bins = probabilityBins([0, .1, .99, 1, null, NaN, -1].map(xgboost_score => ({xgboost_score})));
  assert.equal(bins[0].value, 1);
  assert.equal(bins[1].value, 1);
  assert.equal(bins[9].value, 2);
  assert.equal(bins.reduce((s, b) => s + b.value, 0), 4);
});

test("signed anomaly scores and null gaps produce valid SVG with escaped labels", () => {
  const html = seriesChart([{label: '<bad>', points: [{t: 1, v: -.5}, {t: 2, v: null}, {t: 3, v: -.1}]}], {label: '<svg>', from: 1, to: 3, refs: [-.4]});
  assert.ok(!html.includes('NaN') && !html.includes('Infinity'));
  assert.ok(html.includes('&lt;bad&gt;'));
  assert.match(html, /Threshold -0.40/);
  assert.equal((html.match(/M[\d.]+,/g) ?? []).length, 2);
  assert.ok(!seriesChart([{points: []}], {label: 'empty', from: 0, to: 1}).includes('<svg'));
});

test("metrics preserve absent values, zero and evaluation scope", () => {
  const html = trainingPanels({training_metrics: {xgboost: {recall: 0, median_delay_s: null, evaluation_scope: 'in_sample_diagnostic'}}, feature_importance: {}, splits: {}, evaluation_params: {before_minutes: 10, after_minutes: 30}});
  assert.match(html, /0.0%/);
  assert.match(html, /—/);
  assert.match(html, /in_sample_diagnostic/);
  assert.match(html, /not independent/);
});

test("scores show separate probabilities and raw anomaly scores", () => {
  const html = scorePanels([{window_start_ts_us: 1000000, window_end_ts_us: 61000000, xgboost_score: .7, isolation_forest_score: -.3, xgboost_high: true, isolation_forest_high: false}], [], {xgboost_threshold: .5, isolation_forest_threshold: -.4});
  assert.match(html, /not a probability/);
  assert.match(html, /XGBoost only/);
  assert.ok(!html.includes('NaN'));
});

test("UTC heatmap distinguishes missing hours from observed zero scores", async () => {
  const { scoreHeatmap } = await import('../model.js');
  const html = scoreHeatmap([{window_start_ts_us: Date.UTC(2020,10,3,1) * 1000, xgboost_score: 0}]);
  assert.match(html, /2020-11-03/);
  assert.match(html, /0.00 · 1 window\b/);
  assert.equal((html.match(/class="ml-heat-cell is-missing"/g) ?? []).length, 23);
});
