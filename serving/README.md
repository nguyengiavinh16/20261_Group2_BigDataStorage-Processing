# serving/: sink, API, dashboard (owner: R5)

```
serving/
├── src/cg_serving/
│   ├── mongo_schema.py   # collections + indexes, each mapped to an access pattern       ✅ MLS-03
│   ├── queries.py        # filters, cursors, paging, live-feed tracker (pure, tested)    ✅ MLS-03/05
│   ├── api.py            # FastAPI: alerts, cases, features, wallet risk, WS feed        ✅ MLS-03/05/07
│   ├── telemetry.py      # cg_api_* and cg_ws_clients metrics                            ✅
│   └── sink.py           # Kafka → MongoDB (MLS-04)                                      ⏳ not started
├── dashboard/            # static UI served at /ui (MLS-05), see dashboard/README.md     ✅ code, not verified e2e
├── Dockerfile
└── tests/                # pure logic, API with mongomock, dashboard node tests
```

Trạng thái theo task: MLS-05 và MLS-07 đã có code. Chưa xác minh end-to-end vì sink (MLS-04) chưa có, nên Mongo không có dữ liệu thật để test. Xem `dashboard/README.md` để dùng `?demo=1`.

## Endpoints

| Route | Ghi chú |
|---|---|
| `GET /alerts` | Mới nhất trước, `cursor` phân trang, lọc `symbol`, `exchange`, `alert_type`, `min_risk`, khoảng thời gian |
| `GET /alerts/{id}` | Một alert, bỏ `_id` |
| `GET /cases`, `GET /cases/{id}` | Hồ sơ; chi tiết gồm alert và features từ -30 đến +30 phút |
| `GET /symbols/{s}/features` | Nến 1 phút tăng dần, tối đa 500 dòng |
| `GET /wallets/{addr}/risk` | WalletRisk v1. 404 nghĩa là không có trong dữ liệu R4, không có nghĩa là sạch |
| `WS /ws/alerts` | Đẩy `{"type":"alert","data":...}` cho cảnh báo mới trong `alerts` (không gửi replay). Nhịp tim mỗi ~20 s |
| `GET /metrics` | Prometheus |
| `GET /ui/` | Dashboard tĩnh |
| `GET /docs` | OpenAPI |

Lý do WS dùng polling Mongo thay vì change stream: change stream cần replica set, còn cluster local không chạy replica set.

## Develop without waiting for the detector

```bash
make up && make up-serving
make seed-samples                       # puts sample alerts/features into Kafka
PYTHONPATH=serving/src python -m cg_serving.mongo_schema
PYTHONPATH=serving/src uvicorn cg_serving.api:app --reload --port 8000
```

## Outputs owned here (see brief §6)

O1 alert feed · O2 case page · O3 wallet risk API · O4 graph view (P4) · O5 market dashboard (Superset/Grafana) · O6 evaluation report (ml/).
