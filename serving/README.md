# R5 Serving — MLS-02/03/04/05/07/10

[Toàn bộ lệnh R5](../ml/R5_COMMANDS.md) · [Báo cáo HTML cập nhật](../ml/reports/R5_REPORT.html).

Đồng bộ R3 ngày 21/12/2026: `/metrics` giữ counters chung trong `obs.py`, thêm snapshot
model/retraining cùng O5/O7, không đăng ký trùng Prometheus. `/retraining/runs` trả danh sách
giới hạn, bỏ trường report lớn. Giới hạn và link Grafana model ở `serving/config/local.yaml`;
override qua `CG_SERVING__*`. Trang model trong UI vẫn được giữ.

API FastAPI, sink Kafka → Mongo, dashboard JavaScript/SVG và dashboard Grafana O5/O7.
Thiết kế: [API.md](API.md), [quyết định và wireframe](dashboard/DECISIONS.md).
Trạng thái nghiệm thu đầy đủ: [báo cáo R5](../ml/reports/R5_REPORT.vi.md).

## Xem ngay dữ liệu đính kèm

Chạy từ gốc repo, Python 3.11:

```bash
.venv/bin/pip install -r ml/requirements.txt -r serving/requirements-local.txt
bash serving/run-local.sh --data-dir data --port 8000
```

Mở <http://localhost:8000/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/model>.
Trang **Mô hình ML** nối model MLS-08 đã lưu trong MLflow với dashboard: KPI, giá/volume,
điểm XGBoost/IsolationForest và ngưỡng, phân bố điểm, mức đồng thuận, heatmap giờ UTC,
volume USD, taker buy ratio, metric so với rule, SHAP và phân chia dữ liệu huấn luyện.
Bộ lọc mã/thời gian chỉ thay đổi các biểu đồ replay; KPI và training metrics giữ phạm vi đã ghi.
**Tổng quan** dùng thời gian của replay mới nhất khi xem lịch sử.

Model mặc định đọc từ `local_model_tracking_uri`, `local_model_name`, `local_model_version`
trong `serving/config/local.yaml`; có thể ghi đè bằng `CG_SERVING__*`. `null` version chọn phiên bản
mới nhất lúc khởi động, sau đó ghim version cho cả phiên. Không tự huấn luyện hoặc tải dữ liệu.
Nếu chưa có registry/artifact, giao diện báo chưa có model; `--no-model` chạy replay chỉ dùng rule.
Model một ngày được ghi rõ **in-sample diagnostic**, không phải đánh giá độc lập.
Với Gold đính kèm hiện tại, giá GTO-BTC tính theo BTC; `volume_usd` là USD đã quy đổi từ Gold.

Lệnh chạy chỉ đổi cổng nếu cần: `bash serving/run-local.sh --port 8010`.
Chọn **Hồ sơ** để mở case GTO-BTC với giá/volume ±30 phút và lý do cảnh báo.
Chọn **Chất lượng** để xem O7 theo ngày/nguồn. Ô tra ví nhận địa chỉ trong `data/gold/wallet_risk_preview.csv`.
Đây là demo offline dùng mongomock và Gold có thật; không phải kết quả Kafka/Flink/kind.
Run được ghi rõ trên giao diện. Live vẫn rỗng. Ví có nhãn được nạp từ export, không tự sinh ví.

`/ui/index.html?demo=1` là chế độ dữ liệu giả khác, có banner riêng.

## Chạy trên local kind

```bash
make up
make up-serving
make image-serving
kubectl apply -f serving/k8s/local.yaml
kubectl port-forward -n cg-serving svc/cg-api 8000:8000
make seed-samples
```

Image đúng với script R1: `cg-serving:dev`. Init container tạo index; hai deployment sink xử lý
live/replay độc lập. Mọi host nằm trong ConfigMap và được đọc bằng `load_config()`.
Không dùng docker-compose. Docker daemon và cluster phải đang chạy.

Chạy từng tiến trình trên host, sử dụng Kafka/Mongo của kind:

```bash
export PYTHONPATH=libs/common/src:serving/src
.venv/bin/python -m cg_serving.mongo_schema
.venv/bin/python -m cg_serving.sink --mode live
# terminal khác:
.venv/bin/uvicorn cg_serving.api:app --port 8000
# replay sink, terminal riêng; đổi cổng metrics nếu cùng host:
CG_SERVING__SINK_METRICS_PORT=8002 .venv/bin/python -m cg_serving.sink --mode replay
```

`--batch N`, `--max-messages N` hỗ trợ bài thử hữu hạn. Kafka auto-commit và auto-offset-store
đều tắt; offset chỉ được store/commit sau khi Mongo ghi thành công. Message sai bị log/đếm.
Upsert alert theo `_id=alert_id`; case đếm tập alert ID nên redelivery không tăng count.

## Mongo và replay

| Live | Replay | Khóa |
|---|---|---|
| `alerts` | `alerts_replay` | `alert_id` |
| `cases` | `cases_replay` | live: `case_id`; replay: `run_id\|case_id` |
| `symbol_features_recent` | `symbol_features_replay` | symbol/sàn/window/thời gian, thêm run cho replay |

`wallet_risk`, `wallet_edges`, `data_quality_daily` dùng chung theo snapshot R4. Replay API bắt buộc
`mode=replay&replay_run_id=...`; thiếu mode mặc định chỉ đọc live. Replay không cập nhật live.
Case trả `case_id` ổn định để dashboard mở chi tiết. Features có Date `computed_at` và TTL 7 ngày.
Replay TTL tính từ lúc sink nhận feature để dữ liệu lịch sử không bị xóa ngay.
`computed_at_ts_us` vẫn giữ nguyên event contract.

Nạp export vào Mongo để kiểm tra API độc lập detector:

```bash
PYTHONPATH=libs/common/src:serving/src .venv/bin/python -m cg_serving.load_parquet --dir data/gold
```

Lệnh này chủ động nạp Gold features vào collection phục vụ thông thường, giữ đến 7 ngày từ lúc nạp;
không tạo alert giả. Để nạp **replay/case** từ Gold, dùng `cg_ml.evaluation.attached --mongo`
(xem `ml/README.md`). `wallet_edges` không nạp mặc định vì export hiện tại không có cạnh nối tới ví rủi ro;
CLI `cg_serving.export_edges` phục vụ export Spark khi R4 sẵn sàng.

## O5/O7 và monitoring

- UI `#/market`: top symbol theo volume_z mới nhất từng sàn, heatmap volume_z trung bình theo giờ UTC.
- UI `#/quality`: biểu đồ tỷ lệ hợp lệ và bảng lỗi theo nguồn/ngày từ `gold.data_quality_daily`.
- `/metrics`: metric API/WS cùng snapshot Gold `cg_market_volume_z`, `cg_market_volume_z_hourly`,
  `cg_data_quality_records`. `hour`/`date` là nhãn event time; scrape time không phải thời điểm thị trường.
- Sink expose `cg_sink_messages_total{topic,result}`, `cg_sink_invalid_total{topic}` tại `:8001`.
- R1 bật monitoring rồi apply `serving/k8s/service-monitor.yaml`, import
  `serving/grafana/cryptoguard-r5.json` vào Grafana và chọn Prometheus đang scrape API.
  JSON có O5 theo symbol/sàn/giờ và O7 theo nguồn/ngày; không cần plugin dữ liệu mới.
- Endpoint O5 tối đa 20.000 cửa sổ, mặc định 10.000; O7 tối đa 5.000 dòng. Response ghi `truncated`.
  Snapshot metric dùng tối đa 10.000 cửa sổ/1.000 dòng O7 để giới hạn cardinality local.

Cấu hình mặc định thành phần ở `serving/config/local.yaml`; `CG_SERVING__*` từ shared
`load_config()` ghi đè. Đề nghị R1 chuyển các key này vào config chung khi tích hợp.

## Nối model với API/Mongo của kind

Sau khi sink đã nạp features cho một replay run vào Mongo, dùng môi trường Python có MLflow và
model artifacts để tạo điểm trước khi hiển thị. Lệnh đọc kết nối Mongo từ profile local:

```bash
export PYTHONPATH=libs/common/src:ml/src:serving/src
.venv/bin/python -m cg_serving.model_replay --run-id <replay_run_id>
```

Mở dashboard API thông thường với `?mode=replay&replay_run_id=<replay_run_id>#/model`.
Lệnh lưu `model_scores_replay` và `model_runs`, thay thế kết quả cũ của đúng run khi chạy lại;
không sửa alert của detector. Từ chối run vượt `model_max_windows` (mặc định 10.000) để tránh
cắt dữ liệu âm thầm. API chỉ đọc Mongo, không cần cài XGBoost/MLflow trong image API.
Index cho timeline được tạo bởi `cg_serving.mongo_schema` như các collection khác.
Tích hợp model vào detector live DET-11 vẫn cần phối hợp R3; demo offline có tạo model alert
qua sink và gom case nhưng không phải bằng chứng đã chạy Kafka/Flink/kind.

## Kiểm thử

```bash
make lint test
.venv/bin/ruff check ml serving
.venv/bin/ruff format --check ml serving
.venv/bin/pytest -q ml/tests serving/tests
node --test serving/dashboard/test
.venv/bin/pytest -m integration serving/tests/test_integration.py
```

Bài integration cần Mongo của kind. Test không cluster gồm contract, idempotency, offset sau write,
case pipeline parity, HTTP, replay isolation, WS nhận dữ liệu backlog và batch trùng timestamp.
Đã kiểm tra Chrome headless cho trang model, bộ lọc, overview replay và bố cục desktop/mobile.
Chưa xác minh image build hoặc SLA trên Mongo/Kafka thật.
