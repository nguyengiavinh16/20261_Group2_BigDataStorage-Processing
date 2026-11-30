# Dashboard (MLS-05, v1 done)

Plain HTML + JavaScript (ES modules) + Chart.js, served by FastAPI at `/ui/`. No build step.
Decision and trade-offs: [DECISIONS.md](DECISIONS.md).

| Page | File | Data | Status |
|---|---|---|---|
| Feed (O1): history + live push, filters by type, symbol, min risk | `index.html`, `index.js` | `GET /alerts`, `WS /ws/alerts` | ✅ |
| Case (O2): summary, ±30 min price/volume chart, reasons table, alerts | `cases.html`, `case.js` | `GET /cases/{id}` | ✅ |
| Wallet (O3) | (MLS-07) | `GET /wallets/{address}/risk` | ⏳ |
| Data quality (O7), system (O8), market (O5) | Grafana / Superset (R1 installs, R5 designs content) | | ⏳ |

Shared helpers are in `common.js`. Every value from the API is written with `textContent`, never `innerHTML`.
Open: `http://localhost:8000/` after running uvicorn (see `serving/README.md`).
