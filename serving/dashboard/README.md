# CryptoGuard dashboard

JavaScript ES modules + SVG, served by FastAPI at `/ui/`; no build step.
See the [run guide](../README.md), the [API (Vietnamese)](../API.md) and the [ADR and wireframes (Vietnamese)](DECISIONS.md).

- `#/feed`: REST + WebSocket alert feed, filterable by severity/type/symbol, with cursor-based "load more".
  After filtering, pump alerts from the same run and case are collapsed into one row showing the
  alert count and the highest-scoring sample. Open the case for details. Each case raises a
  notification only for its first critical pump alert, among the 300 most recent cases in the session.
  Dump phases, aggregate figures and stored records are still counted per alert.
- `#/overview`: alert statistics over 14 days; in replay mode the time anchor is the latest alert of the selected run.
- `#/model`: MLS-08 results from the stored MLflow model and replay scores via the API; charts for score, threshold,
  price/volume, heatmap, SHAP, metrics and data split; symbol and time filters derived from the data.
- `#/cases`, `#/cases/<id>`: cases with ±30-minute price/volume charts and related reasons/alerts.
- `#/wallets/<addr>`: risk, taint, label source, nearest bad wallet and the graph if R4 has exported edges.
- `#/market`: top symbols/venues by available features and a volume_z heatmap by UTC hour.
- `#/quality`: O7 by source/day. The Grafana link comes from the API `/settings` config.

With the bundled data, run `bash serving/run-local.sh` and open
<http://localhost:8000/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/model>.
`mode` and `replay_run_id` are preserved on every request/socket when navigating between pages.
`?demo=1` serves synthetic data for testing the feed/case/wallet UI; it is not a Gold export.

The API transport handles timeouts, error statuses and WebSocket reconnects. All data strings inserted into HTML are escaped.
The UI keeps microseconds when calling the API and formats only at the edge. A wallet 404 is never presented as a clean wallet.
Wallets in the current export may have no related edges; the wallet page shows that graph data is missing.

```bash
node --test serving/dashboard/test
```

Tests cover helpers, the contract-shaped demo, run-preserving transport, model charts and filters. Verified in headless Chrome;
the UI SLA (≤2 s per case, <2 s) still needs to be checked on a real cluster. External fonts only affect appearance;
the CSS has font fallbacks so the page remains usable offline.
