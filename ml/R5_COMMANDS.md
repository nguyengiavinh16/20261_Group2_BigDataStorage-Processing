# Sổ lệnh R5 — CryptoGuard

Cập nhật 21/12/2026 · MLS-01 → MLS-10 · Python 3.11 · profile local.
Báo cáo trình bày: [R5_REPORT.html](reports/R5_REPORT.html).
Đồng bộ R3 mới: [trạng thái MLS-06–10](reports/MLS-06-10-R3-sync.vi.md) ·
[lệnh MLS-06 hiện hành](README_COMMANDS.md#mls-06). HTML hợp nhất MLS-01–10 là snapshot ngày 21/12/2026;
không tự cập nhật khi chạy thêm evaluation/training.
Phần có thể nhận review ngay: [bàn giao MLS-01–05](reports/HANDOFF-MLS-01-05.vi.md)
và [MLS-07–10](reports/HANDOFF-MLS-07-10.vi.md).
Chạy từng khối theo nhu cầu, không chạy toàn bộ tài liệu như một script.
Các tiến trình API, sink, dashboard, MLflow và port-forward giữ terminal; dừng bằng Ctrl+C.

## 1. Chuẩn bị môi trường một lần

Điều kiện: Python 3.11; Node để test JavaScript. Docker, kind, kubectl và Helm chỉ cần khi làm việc với cluster của R1.
Lệnh cài dưới đây dùng các requirements đang có trong repo; cần mạng khi package chưa được cài.

```bash
cd '/Users/nguyenleducanh/Downloads/BDS'
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt -r ml/requirements.txt -r serving/requirements-local.txt
.venv/bin/python --version
node --version
mkdir -p ml/.artifacts
```

Nếu máy khác, thay đường dẫn ở lệnh cd. Không cần chạy lại cài đặt mỗi lần mở dashboard.

## 2. Thiết lập trong MỖI terminal R5

Chạy từ gốc repo. PYTHONPATH có batch/src để dùng thêm các công cụ export Spark; việc này không khởi động Spark.

```bash
source .venv/bin/activate
export CG_PROFILE=local
export PYTHONPATH=libs/common/src:ml/src:serving/src:streaming/detector/src:batch/src
export CG_MLFLOW__TRACKING_URI=sqlite:///ml/.artifacts/mlflow.db
export CG_SERVING__LOCAL_MODEL_TRACKING_URI=sqlite:///ml/.artifacts/mlflow.db
export CG_SERVING__LOCAL_MODEL_NAME=cg-pump-model-demo
```

Tracking URI ở trên dành cho SQLite local. Khi dùng MLflow của R1, ghi đè cả hai URI bằng endpoint MLflow đã được R1 xác nhận. Model demo và model đánh giá độc lập dùng registry name khác nhau.

## 3. Đường chạy nhanh cho buổi demo

Thực hiện mục 1 và 2 trước. Gold hiện có cần đủ 4 file: features, pump cases, wallet risk và data quality.

```bash
ls -lh data/gold/symbol_features_1m.parquet data/gold/pump_cases.parquet data/gold/wallet_risk.parquet data/gold/data_quality_daily.parquet
.venv/bin/python -m cg_ml.training.check_data --features data/gold/symbol_features_1m.parquet --events data/gold/pump_cases.parquet --split-mode single_day_demo
bash serving/run-local.sh --data-dir data --port 8010
```

Mở http://localhost:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/model.
Nếu chưa có model, chạy mục 5 ở terminal khác rồi khởi động lại dashboard. Demo đọc Gold thật và model đã lưu, sử dụng mongomock, không cần Kafka hoặc Mongo thật. Giữ nguyên query mode/run khi chuyển trang.

## 4. MLS-01/06 — kiểm tra dữ liệu và đánh giá Gold

Kiểm tra readiness tự động và rule trên feature đã có; không train, không tải lịch sử:

```bash
.venv/bin/python -m cg_ml.training.check_data \
  --features data/gold/symbol_features_1m.parquet \
  --events data/gold/pump_cases.parquet --split-mode auto --with-rule
```

Đánh giá rule v1 và candidate trên Gold, ghi O6 vào thư mục riêng; có log MLflow SQLite từ mục 2:

```bash
.venv/bin/python -m cg_ml.evaluation.attached \
  --data-dir data --run-id r5-attached-gold-v1 \
  --out-dir ml/.artifacts/o6-gold --mlflow
```

Kết quả: O6.md, O6.json, replay_alerts.jsonl trong ml/.artifacts/o6-gold.
Scope offline_gold_diagnostic; không phải replay Kafka/Flink. pump-v2-candidate chưa được R3 duyệt.
Kiểm tra bắt buộc đánh giá độc lập; dữ liệu hiện chỉ một ngày sự kiện nên dự kiến exit code 1:

```bash
.venv/bin/python -m cg_ml.training.check_data \
  --features data/gold/symbol_features_1m.parquet \
  --events data/gold/pump_cases.parquet --split-mode event_time
```

## 5. MLS-08 — train và đăng ký model demo một ngày

Train IsolationForest + XGBoost; mode single_day_demo chỉ dùng symbol/ngày sự kiện, lưu report và đăng ký cg-pump-model-demo. Chạy lại tạo thêm version trong MLflow; không tự ghi đè model chuẩn cg-pump-model.

```bash
.venv/bin/python -m cg_ml.training.train \
  --features data/gold/symbol_features_1m.parquet \
  --events data/gold/pump_cases.parquet \
  --exchange binance --split-mode single_day_demo \
  --run-id mls08-demo-local \
  --out ml/.artifacts/training-single-day.json
```

Chỉ train/ghi report, KHÔNG lưu model vào registry (dashboard không nhận model mới từ lệnh này):

```bash
.venv/bin/python -m cg_ml.training.train \
  --features data/gold/symbol_features_1m.parquet \
  --events data/gold/pump_cases.parquet \
  --split-mode single_day_demo --no-mlflow \
  --run-id mls08-demo-no-registry --out ml/.artifacts/training-no-registry.json
```

Khởi động lại dashboard sau khi đăng ký version mới. Ghim version đã xác nhận nếu muốn tái lập đúng buổi demo:

```bash
CG_SERVING__LOCAL_MODEL_VERSION=4 bash serving/run-local.sh --data-dir data --port 8010
```

Chỉ dùng version 4 khi nó tồn tại trong registry local của máy đó. Bỏ override để chọn bản mới nhất lúc khởi động.

## 6. MLS-08/09 — MLflow và kiểm thử parity

Mở MLflow UI trên SQLite local, giữ terminal:

```bash
.venv/bin/mlflow ui --backend-store-uri sqlite:///ml/.artifacts/mlflow.db --default-artifact-root "$PWD/ml/mlruns" --host 127.0.0.1 --port 5050
```

Mở http://localhost:5050. Xem experiment cryptoguard-pump, registry cg-pump-model-demo, training_report.json, model và isolation_forest.
Registry/metrics nằm trong `ml/.artifacts/mlflow.db`; artifact theo `artifact_uri` của run
và `source` của model trong MLflow. Các run mới trên máy hiện trỏ vào `mlruns/1/` ở gốc repo,
gồm cả thư mục run và logged model. Cờ `default-artifact-root` ở trên chỉ áp dụng cho experiment
mới qua server, không di chuyển artifact của run đã có. Không tự chuyển/xóa thư mục;
xem danh sách tham chiếu trong bản bàn giao trước khi chuyển máy.
Kiểm tra training, đăng ký và offline/online parity bằng test:

```bash
.venv/bin/pytest -q ml/tests/test_training.py ml/tests/test_single_day.py ml/tests/test_scoring.py serving/tests/test_model_dashboard.py
```

Test synthetic kiểm chứng code; không dùng metric synthetic để báo cáo chất lượng model thực.

## 7. MLS-05/07/10 — dashboard và các trang

Bản có model và bản rule-only là hai lựa chọn; dùng hai cổng nếu chạy đồng thời:

```bash
bash serving/run-local.sh --data-dir data --port 8010
```

```bash
bash serving/run-local.sh --data-dir data --port 8011 --no-model
```

Với bản có model ở cổng 8010:

- Model: http://localhost:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/model
- Tổng quan: http://localhost:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/overview
- Feed: http://localhost:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/feed
- Case: http://localhost:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/cases
- Thị trường: http://localhost:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/market
- Chất lượng: http://localhost:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/quality
- Swagger: http://localhost:8010/docs

Tra ví bằng địa chỉ lấy từ data/gold/wallet_risk_preview.csv hoặc endpoint wallet hiện có. Ví không có record trả 404; không có nghĩa ví sạch. Chỉ graph khi R4 có export cạnh phù hợp.
Chế độ dữ liệu GIẢ riêng để xem bố cục feed/case: http://localhost:8010/ui/index.html?demo=1#/overview.

## 8. MLS-03/05/07/10 — kiểm tra HTTP API

Ở terminal khác, giữ dashboard đang chạy. Đổi R5_API_BASE khi kiểm tra API Mongo/kind ở cổng khác.

```bash
R5_API_BASE='http://localhost:8010'
R5_RUN_ID='r5-attached-gold-v1'
curl -fsS "$R5_API_BASE/health"
curl -fsS "$R5_API_BASE/settings"
curl -fsSG "$R5_API_BASE/model/summary" --data-urlencode 'mode=replay' --data-urlencode "replay_run_id=$R5_RUN_ID"
curl -fsSG "$R5_API_BASE/model/scores" --data-urlencode 'mode=replay' --data-urlencode "replay_run_id=$R5_RUN_ID" --data-urlencode 'symbol=GTO-BTC' --data-urlencode 'exchange=binance' --data-urlencode 'limit=20'
curl -fsSG "$R5_API_BASE/alerts" --data-urlencode 'mode=replay' --data-urlencode "replay_run_id=$R5_RUN_ID" --data-urlencode 'limit=10'
curl -fsSG "$R5_API_BASE/cases" --data-urlencode 'mode=replay' --data-urlencode "replay_run_id=$R5_RUN_ID"
curl -fsSG "$R5_API_BASE/market/summary" --data-urlencode 'mode=replay' --data-urlencode "replay_run_id=$R5_RUN_ID"
curl -fsS "$R5_API_BASE/data-quality"
curl -fsSG "$R5_API_BASE/symbols/GTO-BTC/features" --data-urlencode 'mode=replay' --data-urlencode "replay_run_id=$R5_RUN_ID" --data-urlencode 'exchange=binance' --data-urlencode 'limit=20'
curl -fsS "$R5_API_BASE/alerts"
curl -fsS "$R5_API_BASE/metrics"
```

Lệnh /alerts cuối không có replay params kiểm tra live; trong demo offline phải rỗng.
Dùng ID thực lấy từ /alerts hoặc /cases, và địa chỉ trong export; thay các chuỗi THAY_... trước khi chạy:

```bash
R5_ALERT_ID='THAY_ALERT_ID'
R5_CASE_ID='THAY_CASE_ID'
R5_WALLET='THAY_DIA_CHI_VI_LOWERCASE'
curl -fsSG "$R5_API_BASE/alerts/$R5_ALERT_ID" --data-urlencode 'mode=replay' --data-urlencode "replay_run_id=$R5_RUN_ID"
curl -fsSG "$R5_API_BASE/cases/$R5_CASE_ID" --data-urlencode 'mode=replay' --data-urlencode "replay_run_id=$R5_RUN_ID"
curl -fsS "$R5_API_BASE/wallets/$R5_WALLET/risk"
curl -fsSG "$R5_API_BASE/wallets/$R5_WALLET/graph" --data-urlencode 'hops=3'
```

Swagger cũng có thể thử mọi route. WebSocket /ws/alerts được dashboard tự mở và reconnect; không dùng curl HTTP thông thường để kết luận WS hoạt động.

## 9. Kiểm thử R5 và toàn repo

Smoke dữ liệu đính kèm → sink mapping → API bằng mongomock; ghi snapshot mới vào thư mục artifact, không ghi đè bằng chứng cũ:

```bash
.venv/bin/python -m cg_ml.evaluation.smoke --data-dir data --out ml/.artifacts/dashboard-smoke.json
```

Lint/format phạm vi R5, test R5 và contract:

```bash
.venv/bin/ruff check ml serving
.venv/bin/ruff format --check ml serving
.venv/bin/pytest -q ml/tests serving/tests
.venv/bin/pytest -q contracts/tests
node --test serving/dashboard/test
```

Kiểm tra bắt buộc của repo; -k giúp test vẫn chạy nếu lint bị lỗi:

```bash
make lint test
make -k lint test
```

Hai dòng là hai lựa chọn, không cần chạy liên tiếp khi không có thay đổi. Snapshot 15/12/2026: 402 passed Python, 26 passed JavaScript; 39 file format có sẵn ngoài R5 làm make lint chưa xanh.
Chỉ format file thuộc R5 khi cần sửa code:

```bash
.venv/bin/ruff check --fix ml serving
.venv/bin/ruff format ml serving
```

## 10. MLS-03/04 — Mongo thật và sink trên host

Cần R1 đã bật kind + Kafka + Mongo. Đây không phải chế độ mongomock.
Khởi tạo index/TTL; có thể chạy lại:

```bash
.venv/bin/python -m cg_serving.mongo_schema
```

Mỗi tiến trình ở một terminal, chạy lại env mục 2. API đọc Mongo thật, giữ cổng 8000 riêng với demo 8010:

```bash
.venv/bin/uvicorn cg_serving.api:app --host 127.0.0.1 --port 8000
```

```bash
.venv/bin/python -m cg_serving.sink --mode live
```

```bash
CG_SERVING__SINK_METRICS_PORT=8002 .venv/bin/python -m cg_serving.sink --mode replay
```

Sink live mặc định expose metrics ở 8001; replay ở 8002 để tránh đụng cổng khi chạy trên cùng host.
Consumer chạy liên tục. Thử hữu hạn khi biết topic có dữ liệu (vẫn có thể chờ vô hạn nếu không đủ message):

```bash
CG_SERVING__SINK_METRICS_PORT=8003 .venv/bin/python -m cg_serving.sink --mode replay --batch 10 --max-messages 20
```

Integration hiện có kiểm tra Mongo thật qua sink write path + API, không khởi chạy Kafka consumer:

```bash
.venv/bin/pytest -q -m integration serving/tests/test_integration.py
```

Skip khi Mongo không kết nối được không tính là nghiệm thu đạt.

## 11. Nạp Gold vào Mongo và xuất điểm model

Cần Mongo thật ở endpoint load_config(). Nạp snapshot thông thường cho API O5/O7/ví; không tự tạo alert:

```bash
.venv/bin/python -m cg_serving.load_parquet --dir data/gold
```

Nạp bản replay Gold diagnostic có alert/case, không trộn collection live:

```bash
.venv/bin/python -m cg_ml.evaluation.attached \
  --data-dir data --run-id r5-attached-gold-v1 \
  --out-dir ml/.artifacts/o6-mongo --mongo --mlflow
```

Chuẩn bị điểm model cho replay đã có features trong Mongo:

```bash
.venv/bin/python -m cg_serving.model_replay --run-id r5-attached-gold-v1
```

Lệnh cuối lưu model_scores_replay + model_runs và thay kết quả cũ của đúng run, không sửa alert của detector. Giới hạn model_max_windows mặc định 10.000; run vượt giới hạn bị từ chối. API thông thường ở cổng 8000 đọc các điểm đã lưu tại /ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/model.
Các lệnh nạp có upsert, nhưng evaluation.attached sinh alert UUID mới ở mỗi lần; không coi việc nạp lại nhiều lần cùng run là idempotent toàn pipeline. Dùng run ID mới cho mỗi lượt đánh giá thực hoặc xác nhận quy trình dọn run với nhóm.

## 12. MLS-06 — đánh giá replay thực từ R2/R3

<a id="replay-btc"></a>

### Thử nghiệm BTC tách riêng, chờ duyệt ADR-0010

Chỉ sử dụng sau khi nhóm duyệt [ADR-0010](../docs/decisions/ADR-0010-btc-replay.md)
và danh sách vụ, ngày đối chứng. Ví dụ GTO-BTC dưới đây minh họa cách chạy,
chưa xác nhận có đủ ZIP trên MinIO. Cần dùng image và cấu hình từ cùng nhánh.

1. **R4** kiểm tra symbol đã được ánh xạ. Chạy DAG `binance_vision_daily` với
   cấu hình dưới đây. Xác nhận có hai ZIP trade và bốn ZIP kline BTCUSDT
   của 29–30/10 và 02–03/11 trong Bronze. Kiểm tra checksum và ngày đối
   chứng với danh sách nhãn đầy đủ. Các ZIP tỷ giá được tính vào budget.

~~~json
{"symbols":["GTO-BTC"],"dates":["2020-10-30","2020-11-03"],"replay_btc_usd":true}
~~~

2. **R2** chạy từ thư mục gốc trong WSL với profile local và môi trường
   Python đã cài các dependency. Giữ manifest riêng cho từng run.

~~~bash
export CG_PROFILE=local
export PYTHONPATH=libs/common/src:ingest/src:streaming/detector/src:serving/src:ml/src
export REPLAY_RUN_ID="$(python -c 'from replay.binance_vision import generate_run_id; print(generate_run_id())')"
MANIFEST="data/tmp/$REPLAY_RUN_ID.json"
python -m replay.binance_vision --btc-usd --symbol GTOBTC \
  --date 2020-10-30 --date 2020-11-03 --speed 0 \
  --run-id "$REPLAY_RUN_ID" --manifest-out "$MANIFEST"
~~~

3. **R3** chờ R2 ghi xong Kafka. Kiểm tra `delivery_errors`, `missing_rates`
   và `skipped_bad_rows` đều bằng 0. Chạy [detector replay có giới hạn](../streaming/detector/README.md#run-one-bounded-replay)
   với đúng `REPLAY_RUN_ID`. Không dùng baseline chứa dữ liệu tương lai.
   Chờ Flink hoàn tất và sink replay ghi hết hai topic vào Mongo.

4. **R5** đặt `R5_EVENTS` thành đường dẫn CSV đã duyệt theo định dạng
   `ml/evaluation/pump_events_candidates.csv`. Giữ các nhãn cùng cặp để
   loại ngày đối chứng trùng vụ. Dùng lại shell của bước 2.

~~~bash
python -m cg_ml.evaluation.run --events "${R5_EVENTS:?Cần CSV đã duyệt}" \
  --btc-manifest "$MANIFEST" --mongo --run-id "$REPLAY_RUN_ID" \
  --days-covered 2 --version pump-v1 --out-dir ml/.artifacts/replay-evaluation
~~~

Nếu xuất dữ liệu ra file, thay `--mongo` bằng `--alerts-file "$ALERTS" --features-file "$FEATURES"`.
Mỗi dòng JSONL chứa một message v1 của đúng run, không bọc thêm metadata Kafka.
Chỉ dùng file alert rỗng sau khi xác nhận run thực sự không phát alert.
R5 kiểm tra cửa sổ 60 giây, khối lượng USD, số giao dịch và số cặp symbol/ngày.
Ngày đối chứng phải nằm ngoài khoảng ±2 ngày quanh nhãn cùng cặp.
Báo cáo MD và JSON nằm trong thư mục con `btc-previous-closed-1m-v1`.
Một vụ chỉ đủ thử luồng. Cần ít nhất 5 vụ trước khi kết luận.
Metric chỉ dùng pump Binance; `ALL` và dump không làm tăng số alert pump.
Receipt `<run>.tracking.json` ghi trạng thái MLflow và ID run khi thành công.
Kiểm tra `status=logged` trước khi coi phần lưu MLflow của MLS-06 đã đạt.

Với Weighted của bản bàn giao R3, dùng `--version pump-v2-e10-weighted` và đúng cấu hình
detector ở tài liệu R3. V1 vẫn là mặc định. Mỗi phương án cần run mới và cùng bộ dữ liệu đối chứng.

### Replay strict USD mặc định

Cần danh sách vụ đã kiểm tra coverage, replay_run_id thực và days_covered là số cặp symbol/ngày được replay, không mặc định bằng số ngày lịch. Protocol strict USD hiện có thể loại GTO-BTC; Gold diagnostic dùng USD conversion là luồng riêng.
Thay đường dẫn, run ID và coverage thật trước khi chạy:

```bash
R5_EVENTS='THAY_DUONG_DAN_EVENTS.csv'
R5_ALERTS='THAY_DUONG_DAN_REPLAY_ALERTS.jsonl'
R5_RUN_ID='THAY_REPLAY_RUN_ID'
R5_DAYS_COVERED='THAY_SO_CAP_SYMBOL_NGAY'
.venv/bin/python -m cg_ml.evaluation.run \
  --events "$R5_EVENTS" --alerts-file "$R5_ALERTS" \
  --run-id "$R5_RUN_ID" --days-covered "$R5_DAYS_COVERED" \
  --before-minutes 10 --after-minutes 30 \
  --version pump-v1 --out-dir ml/.artifacts/replay-evaluation
```

Đọc trực tiếp alerts_replay trong Mongo thay cho JSONL:

```bash
.venv/bin/python -m cg_ml.evaluation.run \
  --events "$R5_EVENTS" --mongo --run-id "$R5_RUN_ID" \
  --days-covered "$R5_DAYS_COVERED" --version pump-v1 \
  --out-dir ml/.artifacts/replay-evaluation
```

--version có thể lặp lại để giữ cả version không có alert. Logging MLflow bật mặc định; thêm --no-mlflow khi chỉ cần report local. Luôn đọc log để biết việc log MLflow có thực sự thành công.

## 13. R1 phối hợp — triển khai local kind

Những lệnh dưới cần quyền/context cluster của dự án. Không cần chạy lại make up nếu cluster đang có; thống nhất với R1 trước khi dùng hạ tầng chung. Đây là hướng dẫn, không phải bằng chứng đã deploy.

```bash
docker info
kind get clusters
kubectl config current-context
make status
```

Bật các thành phần khi cần, theo quy trình R1:

```bash
make up
make up-serving
make image-serving
kubectl apply -f serving/k8s/local.yaml
kubectl -n cg-serving rollout status deployment/cg-api
kubectl -n cg-serving rollout status deployment/cg-sink-live
kubectl -n cg-serving rollout status deployment/cg-sink-replay
kubectl -n cg-serving get pods,svc
```

Port-forward API cluster trong một terminal riêng; đừng chạy API host cùng cổng 8000:

```bash
kubectl port-forward -n cg-serving svc/cg-api 8000:8000
```

Seed message mẫu sau khi Kafka/topic đã sẵn sàng, quan sát live feed của API thật:

```bash
make seed-samples
kubectl -n cg-serving logs deployment/cg-api --tail=100
kubectl -n cg-serving logs deployment/cg-sink-live --tail=100
kubectl -n cg-serving logs deployment/cg-sink-replay --tail=100
```

R2/R3 vẫn phải chạy replay/detector riêng; seed không thay bài kiểm thử replay sự kiện thật.

## 14. O5/O7 — Prometheus và Grafana

Cần R1 đã cài monitoring; ServiceMonitor chỉ dùng khi CRD tồn tại và Prometheus có cấu hình chọn nó:

```bash
make up-monitoring
kubectl apply -f serving/k8s/service-monitor.yaml
kubectl -n cg-serving get servicemonitor
curl -fsS http://localhost:8000/metrics
```

Mở http://localhost:30300 rồi import serving/grafana/cryptoguard-r5.json, chọn Prometheus đang scrape API. Kiểm tra cg_market_volume_z, cg_market_volume_z_hourly, cg_data_quality_records cùng các metric cg_api_*, cg_ws_clients. Metric sink cg_sink_* chạy ở deployment sink, không phải /metrics của API.

## 15. MLS-08 — export Spark và training độc lập khi đủ dữ liệu

Tùy chọn, cần Spark + Iceberg/MinIO của R1/R4, Java và phiên bản/JAR theo image nhóm. Các requirements R5 không tự cài Spark runtime. Không dùng bước này để tải full history; local chỉ tối đa 7 ngày và 10 symbol. Export hiện lọc ngày/sàn, không có cờ chọn symbol; chỉ dùng khi bảng của R4 đã nằm trong budget.

```bash
R5_FROM='THAY_NGAY_DAU_YYYY-MM-DD'
R5_TO='THAY_NGAY_CUOI_YYYY-MM-DD'
.venv/bin/python -m cg_ml.training.export_gold \
  --from "$R5_FROM" --to "$R5_TO" --exchange binance --out-dir data/tmp
```

Có >=3 ngày sự kiện dùng được, cả hai lớp trong từng split và dữ liệu đối chứng phù hợp mới chạy đánh giá độc lập. Model chuẩn dùng registry cg-pump-model:

```bash
.venv/bin/python -m cg_ml.training.check_data \
  --features data/tmp/gold_features.parquet --events data/tmp/pump_cases.csv --split-mode event_time
.venv/bin/python -m cg_ml.training.train \
  --features data/tmp/gold_features.parquet --events data/tmp/pump_cases.csv \
  --split-mode event_time --run-id mls08-event-time-local \
  --out ml/.artifacts/training-event-time.json
```

Không chạy bước train tiếp khi readiness thất bại. Cần >=5 sự kiện test để báo cáo có thể conclusive; vẫn phải xem scope/coverage.
Để dashboard chủ động dùng registry chuẩn sau khi đã có model hợp lệ:

```bash
CG_SERVING__LOCAL_MODEL_NAME=cg-pump-model bash serving/run-local.sh --data-dir data --port 8010
```

## 16. MLS-07 — export graph từ Spark khi R4 có cạnh

Cần gold.wallet_edges và gold.wallet_risk cùng as_of_date, Spark/MinIO/Mongo theo cấu hình nhóm. Không tự sinh cạnh để lấp đường đi thiếu.

```bash
R5_GRAPH_DATE='THAY_NGAY_YYYY-MM-DD'
.venv/bin/python -m cg_serving.export_edges --date "$R5_GRAPH_DATE"
```

## 17. Mở báo cáo HTML và xuất PDF

macOS mở file trực tiếp; trên hệ điều hành khác dùng trình duyệt mở cùng file. HTML không cần mạng, không dùng font/CDN ngoài:

```bash
open ml/reports/R5_REPORT.html
```

Trong trình duyệt chọn In / Lưu PDF hoặc Cmd+P. Có thể phục vụ thư mục repo bằng HTTP để tải cả JSON bằng chứng; giữ terminal:

```bash
.venv/bin/python -m http.server 8070 --bind 127.0.0.1 --directory .
```

Mở http://localhost:8070/ml/reports/R5_REPORT.html. Báo cáo là snapshot; chạy lại evaluation/training không tự sửa các số đã ghi trong HTML.

## 18. Tra cứu cờ CLI và xử lý lỗi

```bash
.venv/bin/python -m cg_ml.evaluation.attached --help
.venv/bin/python -m cg_ml.evaluation.run --help
.venv/bin/python -m cg_ml.evaluation.smoke --help
.venv/bin/python -m cg_ml.training.check_data --help
.venv/bin/python -m cg_ml.training.train --help
.venv/bin/python -m cg_ml.training.export_gold --help
.venv/bin/python -m cg_serving.local_demo --help
.venv/bin/python -m cg_serving.model_replay --help
.venv/bin/python -m cg_serving.sink --help
.venv/bin/python -m cg_serving.load_parquet --help
.venv/bin/python -m cg_serving.export_edges --help
lsof -nP -iTCP:8010 -sTCP:LISTEN
```

ModuleNotFoundError: quay về gốc repo và chạy lại mục 2. Thiếu model: kiểm tra URI/name/version, chạy mục 5 rồi restart dashboard. Không thấy dữ liệu lịch sử: giữ mode=replay và replay_run_id đúng. Cổng bận: dùng --port khác hoặc dừng tiến trình của chính mình bằng Ctrl+C. Không dùng make down để giải quyết lỗi cổng vì lệnh đó xóa cluster/dữ liệu PVC. Không có lệnh commit/push trong sổ này.
