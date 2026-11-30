# serving/: sink, API, dashboard (owner: R5)

```
serving/
├── src/cg_serving/
│   ├── mongo_schema.py   # collections + indexes, each mapped to an access pattern  ✅
│   ├── queries.py        # pure: validation, Mongo filters, cursors, shaping        ✅ (MLS-03)
│   ├── repo.py           # Mongo access (thin)                                       ✅ (MLS-03)
│   ├── obs.py            # Prometheus metrics (cg_api_*, cg_sink_*, cg_ws_clients)  ✅
│   ├── sink_logic.py     # pure: message → Mongo ops, idempotent case upsert         ✅ (MLS-04)
│   ├── sink.py           # Kafka → MongoDB engine wiring (commit after write)       ✅ (MLS-04)
│   └── api.py            # FastAPI: alerts ✅, cases ✅, features ✅, /ws/alerts ✅, UI ✅ (MLS-05); wallets ⏳ (MLS-07)
├── dashboard/            # UI (MLS-05): index.html (feed), cases.html (case + chart), plain JS  ✅
├── Dockerfile
└── tests/
```

## Develop without waiting for the detector

```bash
make up && make up-serving
make seed-samples                       # puts sample alerts/features into Kafka
PYTHONPATH=serving/src python -m cg_serving.mongo_schema
PYTHONPATH=serving/src uvicorn cg_serving.api:app --reload --port 8000
```

## Sink (Kafka → Mongo)

```bash
make up && make up-serving && make seed-samples
PYTHONPATH=serving/src python -m cg_serving.mongo_schema          # indexes (idempotent)
PYTHONPATH=serving/src python -m cg_serving.sink --mode live      # alerts.v1, features.symbol_1m.v1
PYTHONPATH=serving/src python -m cg_serving.sink --mode replay    # replay.alerts.v1 → alerts_replay
```

Rules: invalid messages are logged (`reason`) and counted in `cg_sink_invalid`; nothing is written for them.
A replay alert on a live topic (or a live alert in replay mode) is rejected. Live cases close after
`detector.case_merge_minutes` without alerts (checked every 30 s).

## Dashboard (MLS-05)

```bash
PYTHONPATH=serving/src uvicorn cg_serving.api:app --reload --port 8000
# http://localhost:8000/        feed (O1): history + live push, filters by type, symbol, risk
# http://localhost:8000/ui/cases.html?id=<case_id>   case page (O2): chart ±30 min, reasons, alerts
# http://localhost:8000/docs    OpenAPI
```

The live feed polls Mongo every second (no replica set needed). Decision: `dashboard/DECISIONS.md`.
Chart.js is loaded from cdnjs (pinned version; see the VERIFY comment in `cases.html`).

## API design

Routes, query parameters, cursor pagination, WebSocket protocol and wireframes: [API.md](API.md).
Dashboard stack and live-feed decision: [dashboard/DECISIONS.md](dashboard/DECISIONS.md).

## Outputs owned here (see brief §6)

O1 alert feed · O2 case page · O3 wallet risk API · O4 graph view (P4) · O5 market dashboard (Superset/Grafana) · O6 evaluation report (ml/).
