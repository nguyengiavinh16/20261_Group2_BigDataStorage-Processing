# CryptoGuard R5 · Sổ lệnh MLS-01 đến MLS-10 và retrain

Cập nhật 22/12/2026, đối chiếu tài liệu `R5-MLS-01-10-Retrain.md` với các file hiện có trong project `20261_Group2_BigDataStorage-Processing-thai 2`.
Python 3.11 · profile local · Spark local dùng JDK 17 và PySpark 3.5.3.
Chạy từng khối từ gốc repo. UI, API, sink và port-forward giữ terminal; dùng tab khác cho bước kế tiếp và Ctrl+C để dừng.

## A. Chọn command theo task

Máy hiện không có `~/Downloads/r5.sh`. Dùng các lệnh đầy đủ ở từng mục dưới hoặc hai script đã có: `ml/scripts/run-collector.sh`, `serving/scripts/run-local.sh`.
Đầu tiên chạy mục C trong mỗi tab. Không chạy toàn bộ Markdown như một script.

| Task / mục | Command và kết quả |
|---|---|
| MLS-01 | CSV protocol + `cg_ml.training.check_data`; kiểm tra coverage, không train. |
| MLS-02 | OpenAPI + test API/query; tài liệu `serving/docs/API.md`, `serving/docs/DASHBOARD_DESIGN.md`. |
| MLS-03 | Test offline hoặc Mongo index + API thật ở 8000. |
| MLS-04 | Test sink; consumer thật live/replay chạy hai terminal, cổng metric 8001/8002. |
| MLS-05 | Dashboard mẫu ở 8011; Gold rule/model bằng `serving/scripts/run-local.sh` ở 8010. |
| MLS-06 | O6 Gold local; replay R2/R3 dùng `cg_ml.evaluation.run` với coverage thực. |
| MLS-07 | Test và truy vấn wallet risk/graph; export cạnh cần Gold của R4. |
| MLS-08A | `bash ml/scripts/run-collector.sh "$DATA_ROOT" forest` hoặc `spark` hoặc `both`. |
| MLS-08B | IsolationForest + XGBoost demo; registry `cg-pump-model-demo` trong `mlflow.db`. |
| MLS-09 | Scoring parity + API điểm model; tích hợp live cần R3 DET-11. |
| MLS-10 | O5/O7, HTML/slide, smoke và lint/test. |
| Retrain | `cg_ml.jobs.train_mllib`; GBT + KMeans, registry Spark `collector.db`, UI ở 5001. |

## B. Cài đặt khi còn thiếu

Môi trường `.venv` hiện chạy được Python 3.11. Chỉ tạo môi trường nếu chưa có; không cần tải ZIP hay chạy trình vá.

```bash
cd "$HOME/Documents/20261_Group2_BigDataStorage-Processing-thai 2"
if [ ! -d .venv ]; then python3.11 -m venv .venv; fi
.venv/bin/python --version
node --version
```

Cài requirements hiện có khi thiếu thư viện; `boto3 redis` phục vụ thêm test ingest/batch. Cần mạng nếu package chưa có:

```bash
.venv/bin/python -m pip install -r requirements-dev.txt -r ml/requirements.txt \
  -r serving/requirements-local.txt boto3 redis
```

Chỉ khi cần Spark và chưa có runtime phù hợp:

```bash
.venv/bin/python -m pip install 'pyspark==3.5.3' 'numpy<2'
```

Giữ phiên bản thư viện đã dùng lưu model nếu cần tải lại artifact cũ. Không cần cài lại toàn bộ package mỗi lần mở dashboard.

| Snapshot hiện có | Dùng cho |
|---|---|
| `data/r5/gold/` | Features đã gắn `source` + pump cases; kiểm tra training, live collector và retrain Spark. |
| `data/gold/` | Features + pump cases + wallet risk + data quality; dashboard, smoke và ví. Features chưa gắn nguồn, training có thể phục hồi từ `data/silver/trades.parquet`. |

Dashboard cần bốn file Gold nên dùng `data/gold` cho dashboard/O6/smoke. `data/r5` chỉ có hai file phục vụ training. Metadata `source` hiện đã được bỏ đúng lúc chuyển Gold sang message v1; Kafka contract giữ nguyên.

## C. Thiết lập ở mỗi terminal

Bản `.venv` đã di chuyển từ Downloads nên activation/launcher có thể trỏ đường dẫn cũ. Không cần kích hoạt môi trường; gọi `.venv/bin/python -m ...` từ đúng project, kể cả terminal đang hiển thị `(base)`.

```bash
cd "$HOME/Documents/20261_Group2_BigDataStorage-Processing-thai 2"
mkdir -p ml/.artifacts
set -o pipefail
export CG_PROFILE=local
export PYTHONPATH="$PWD/ml/src:$PWD/libs/common/src:$PWD/serving/src:$PWD/streaming/detector/src:$PWD/batch/src:$PWD/ingest/src:$PWD/streaming/normalizer/src"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
export CG_MLFLOW__TRACKING_URI="sqlite:///$PWD/ml/.artifacts/mlflow.db"
export CG_SERVING__LOCAL_MODEL_TRACKING_URI="$CG_MLFLOW__TRACKING_URI"
export CG_SERVING__LOCAL_MODEL_NAME=cg-pump-model-demo
export MLFLOW_TRACKING_URI="$CG_MLFLOW__TRACKING_URI"
export SPARK_DB="sqlite:///$PWD/ml/.artifacts/collector.db"
export DATA_ROOT="${R5_DATA:-data/r5}"
if [ ! -f "$DATA_ROOT/gold/symbol_features_1m.parquet" ]; then export DATA_ROOT=data; fi
export FULL_ROOT="${R5_FULL:-data}"
export FEATURES="$DATA_ROOT/gold/symbol_features_1m.parquet"
export EVENTS="$DATA_ROOT/gold/pump_cases.parquet"
export API=http://127.0.0.1:8000
export REPLAY_ID=r5-attached-gold-v1
.venv/bin/python -c 'import sys,cg_ml,cg_serving; print(sys.executable); print(cg_ml.__file__); print(cg_serving.__file__)'
ls -lh "$FEATURES" "$EVENTS"
```

Lấy ngày UTC cuối có features Binance 60 giây hoàn chỉnh thay cho ngày cố định. Chạy lại khi đổi snapshot; với dữ liệu hiện có kết quả là `2026-12-08`:

```bash
export AS_OF="$(.venv/bin/python - <<'PY'
import os
import pandas as pd
f = pd.read_parquet(os.environ["FEATURES"])
f = f.loc[(f.exchange == "binance") & (f.window_seconds == 60) & f.is_complete.eq(True)]
if f.empty:
    raise SystemExit("Không có cửa sổ Binance hoàn chỉnh để chọn AS_OF")
print(pd.to_datetime(f.window_start_ts_us.max(), unit="us", utc=True).date())
PY
)"
printf 'DATA_ROOT=%s\nFULL_ROOT=%s\nAS_OF=%s\n' "$DATA_ROOT" "$FULL_ROOT" "$AS_OF"
```

Terminal chạy Spark trên Mac cần thêm JDK 17. Máy hiện có Homebrew JDK 17 nhưng `java_home` chưa liệt kê bản này, nên ưu tiên Homebrew:

```bash
if command -v brew >/dev/null 2>&1 && [ -x "$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home/bin/java" ]; then
  export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
else
  export JAVA_HOME="$(/usr/libexec/java_home -F -v 17)"
fi
export PATH="$JAVA_HOME/bin:$PATH"
"$JAVA_HOME/bin/java" -version
.venv/bin/python -c 'import pyspark; print(pyspark.__version__)'
```

Kiểm tra Java in ra 17 trước khi mở Spark. `SPARK_LOCAL_IP=127.0.0.1` dành cho local; khi chuyển sang job phân tán, dùng mạng/catalog của nhóm. Trên WSL2 đặt `JAVA_HOME` theo JDK 17 của máy đó.

## MLS-01 · Kiểm tra danh sách sự kiện và dữ liệu

Protocol nằm ở `ml/docs/EVALUATION_PROTOCOL.md`, nội dung cần chốt với R3/R4 ở `ml/docs/EVALUATION_REVIEW.md`. Chạy bộ lọc replay nghiêm ngặt ngay trên CSV trong repo.

```bash
.venv/bin/python - <<'PY'
from collections import Counter
from cg_ml.evaluation.events import load_events
s = load_events("ml/evaluation/pump_events_candidates.csv")
print("Giữ lại", len(s.events), "Loại", len(s.rejected))
print(Counter(r.reason for r in s.rejected))
PY
.venv/bin/python -m pytest -q ml/tests/test_events.py ml/tests/test_usd_events.py
```

Kết quả với CSV hiện tại là **0/318** được giữ lại. Có 314 dòng dùng quote BTC và 4 dòng thiếu dữ liệu giao dịch. Khi tính O6 cho replay thật, dùng CSV đã xác nhận độ phủ từ R2/R3/R4. Luồng Gold có cơ chế kiểm tra riêng cho các cặp đã quy đổi USD.

MLS-01 vẫn cần R3/R4 đồng ý protocol trong PR. Chạy command thành công chưa thay cho tiêu chí này.

Khi R4 đã cung cấp Parquet, kiểm tra khả năng train và chạy rule trên các dòng hiện có.

```bash
ls -lh "$FEATURES" "$EVENTS"
.venv/bin/python -m cg_ml.training.check_data --features "$FEATURES" --events "$EVENTS" \
  --source binance_vision --split-mode auto --with-rule
```

## MLS-02 · Kiểm tra thiết kế API và giao diện

Xem `serving/docs/API.md`, quyết định thiết kế và xuất danh sách route từ OpenAPI. Lệnh này không cần kết nối Mongo.

```bash
head -n 40 serving/docs/DASHBOARD_DESIGN.md
.venv/bin/python - <<'PY'
from cg_serving.api import app
for path, methods in app.openapi()["paths"].items():
    print(",".join(methods).upper(), path)
PY
.venv/bin/python -m pytest -q serving/tests/test_api.py serving/tests/test_queries.py
```

Để xem Swagger, chạy API ở MLS-03, rồi mở [Swagger UI](http://127.0.0.1:8000/docs).

## MLS-03 · MongoDB, index và FastAPI

Kiểm tra offline bằng test.

```bash
.venv/bin/python -m pytest -q serving/tests/test_serving.py serving/tests/test_repo.py
```

Với Mongo thật, kiểm tra đúng cấu hình trước khi tạo index và TTL. Mở terminal A.

```bash
.venv/bin/python -m cg_serving.mongo_schema
.venv/bin/python -m uvicorn cg_serving.api:app --host 127.0.0.1 --port 8000
```

Ở terminal B đã thiết lập biến môi trường, kiểm tra API. Health chỉ xác nhận API đang phản hồi. Truy vấn alerts kiểm tra thêm đường đọc Mongo.

```bash
curl -fsS "$API/health"
curl -fsS "$API/settings"
curl -fsS "$API/alerts?limit=10"
curl -fsS "$API/cases?limit=10"
```

Để nạp snapshot Gold vào Mongo thật khi đã có đủ dữ liệu, dùng lệnh sau. Lệnh sẽ ghi dữ liệu.

```bash
.venv/bin/python -m cg_serving.load_parquet --dir "$FULL_ROOT/gold"
```

## MLS-04 · Sink Kafka sang MongoDB

Test xử lý message, phân tách live/replay và chạy consumer bằng dữ liệu kiểm thử.

```bash
.venv/bin/python -m pytest -q serving/tests/test_sink_logic.py serving/tests/test_sink_processor.py serving/tests/test_sink_run.py
```

Khi Kafka, topic và Mongo đã sẵn sàng, mở hai terminal riêng. Nếu sink trên cluster đã xử lý cùng consumer group thì tránh khởi chạy thêm bản host ngoài ý muốn.

**Terminal C · Live**

```bash
CG_SERVING__SINK_METRICS_PORT=8001 .venv/bin/python -m cg_serving.sink --mode live
```

**Terminal D · Replay**

```bash
CG_SERVING__SINK_METRICS_PORT=8002 .venv/bin/python -m cg_serving.sink --mode replay
```

Kiểm tra đường ghi sink → Mongo → API bằng database test riêng. Bài này bỏ qua khi Mongo không kết nối được, không kiểm tra Kafka consumer thật.

```bash
.venv/bin/python -m pytest -q -rs -m integration serving/tests/test_integration.py
```

## MLS-05 · Dashboard, feed, case và WebSocket

**Dữ liệu mẫu, không cần Gold, Kafka hay Mongo.** Chạy từ gốc repo.

```bash
.venv/bin/python -m http.server 8011 --bind 127.0.0.1 --directory serving/dashboard
```

Mở [dashboard mẫu](http://127.0.0.1:8011/index.html?demo=1#/overview). Giữ `demo=1` để giao diện dùng dữ liệu mô phỏng. Nếu dùng API thật ở MLS-03, mở [feed live](http://127.0.0.1:8000/ui/index.html#/feed).

**Replay Gold bằng Mongo giả.** Kiểm tra đủ bốn file trước khi mở dashboard. Lệnh dưới dùng rule.

```bash
ls -lh "$FULL_ROOT/gold/symbol_features_1m.parquet" "$FULL_ROOT/gold/pump_cases.parquet" \
  "$FULL_ROOT/gold/wallet_risk.parquet" "$FULL_ROOT/gold/data_quality_daily.parquet"
bash serving/scripts/run-local.sh --data-dir "$FULL_ROOT" --port 8010 --no-model
```

Để dùng model demo đã đăng ký ở MLS-08B, dừng bản rule ở cổng 8010, rồi chạy lại.

```bash
bash serving/scripts/run-local.sh --data-dir "$FULL_ROOT" --port 8010
```

Mở [feed replay](http://127.0.0.1:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/feed), [case](http://127.0.0.1:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/cases) hoặc [model demo](http://127.0.0.1:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/model).

```bash
node --test serving/dashboard/test/*.test.mjs
.venv/bin/python -m pytest -q serving/tests/test_r5_workflow.py
```

## MLS-06 · Chạy đánh giá O6

**Kiểm tra công cụ bằng file mẫu có sẵn trong repo.** Tạo một sự kiện và bản sao cảnh báo có mã replay riêng trong thư mục tạm. Bài này chỉ kiểm tra công cụ xuất báo cáo.

```bash
export SAMPLE_DIR="$(mktemp -d)"
.venv/bin/python - <<'PY'
import json, os
from pathlib import Path
d = Path(os.environ["SAMPLE_DIR"])
a = json.loads(Path("contracts/samples/alert.valid.jsonl").read_text().splitlines()[0])
a["replay_run_id"] = "r5-sample"
(d / "alerts.jsonl").write_text(json.dumps(a) + "\n")
(d / "events.csv").write_text(
    "event_id,symbol,exchange,quote,start_ts_us,has_trade_data\n"
    f"sample,{a['symbol']},{a['exchange']},USDT,{a['window_start_ts_us']},true\n"
)
PY
.venv/bin/python -m cg_ml.evaluation.run --events "$SAMPLE_DIR/events.csv" \
  --alerts-file "$SAMPLE_DIR/alerts.jsonl" --run-id r5-sample --days-covered 1 \
  --version pump-v1 --no-mlflow --out-dir "$SAMPLE_DIR"
cat "$SAMPLE_DIR/r5-sample.md"
```

**Đánh giá Gold offline.** Dùng snapshot đầy đủ tại `FULL_ROOT` (mặc định `data`). Kết quả là `O6.md`, `O6.json` và `replay_alerts.jsonl`. Bỏ `--mlflow` nếu chỉ cần file. Scope là `offline_gold_diagnostic`; `pump-v2-candidate` chưa được R3 duyệt. Kết quả này chưa thay cho replay Kafka/Flink của MLS-06.

```bash
.venv/bin/python -m cg_ml.evaluation.attached --data-dir "$FULL_ROOT" --run-id "$REPLAY_ID" \
  --out-dir ml/.artifacts/o6-gold --mlflow
```

**Replay thực từ R2/R3.** Nhập đường dẫn CSV sự kiện, JSONL cảnh báo, ID đúng với trường replay_run_id và số cặp symbol/ngày đã phát lại. Nếu có dữ liệu trong Mongo, thay `--alerts-file "$ALERTS_FILE"` bằng `--mongo` và bỏ dòng hỏi JSONL.

```bash
printf 'CSV sự kiện đã kiểm tra coverage > '
read -r REPLAY_EVENTS
printf 'JSONL cảnh báo replay > '
read -r ALERTS_FILE
printf 'replay_run_id thực > '
read -r RUN_ID
printf 'Số cặp symbol/ngày đã replay > '
read -r DAYS
.venv/bin/python -m cg_ml.evaluation.run --events "$REPLAY_EVENTS" --alerts-file "$ALERTS_FILE" \
  --run-id "$RUN_ID" --days-covered "$DAYS" --before-minutes 10 --after-minutes 30 \
  --version pump-v1 --out-dir "ml/.artifacts/o6-$RUN_ID"
```

<a id="replay-btc"></a>

### MLS-06 BTC · Thử nghiệm tách riêng, chờ duyệt ADR-0010

Chỉ sử dụng sau khi nhóm duyệt [ADR-0010](../../docs/decisions/ADR-0010-btc-replay.md)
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
   và `skipped_bad_rows` đều bằng 0. Chạy [detector replay có giới hạn](../../streaming/detector/README.md#run-one-bounded-replay)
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

## MLS-07 · Tra cứu rủi ro ví và graph

```bash
.venv/bin/python -m pytest -q serving/tests/test_graph.py serving/tests/test_contract_output.py
```

Khi API MLS-03 có dữ liệu ví, nhập địa chỉ thực của ví đã có trong Mongo. Nếu dùng demo Gold ở MLS-05, đổi `API` sang `http://127.0.0.1:8010` trong terminal truy vấn.

```bash
printf 'Địa chỉ ví 0x viết thường > '
read -r WALLET
curl -fsS "$API/wallets/$WALLET/risk"
curl -fsS "$API/wallets/$WALLET/graph?hops=3"
```

Dashboard mongomock không tự nạp `wallet_edges.parquet`. Graph cần dữ liệu cạnh. Khi R4 đã có wallet_edges và wallet_risk cùng ngày, lệnh dưới xuất cạnh từ Spark sang Mongo thật. Phản hồi 404 không chứng minh ví an toàn.

```bash
printf 'Ngày có dữ liệu cạnh YYYY-MM-DD > '
read -r GRAPH_DATE
.venv/bin/python -m cg_serving.export_edges --date "$GRAPH_DATE"
```

## MLS-08A · Train trên dữ liệu collector chưa gắn nhãn

Các lệnh dưới cần mục C; Spark còn cần Java 17. Chọn một trong ba chế độ. Script tự tìm ngày cuối có live. Kết quả từng lần chạy nằm trong thư mục riêng `ml/.artifacts/collector-*`. Lệnh `both` chạy IsolationForest và KMeans ở chế độ chẩn đoán. Không có bước đăng ký GBT hoặc đổi alias trong chế độ này.

```bash
bash ml/scripts/run-collector.sh "$DATA_ROOT" both
```

```bash
bash ml/scripts/run-collector.sh "$DATA_ROOT" forest
```

```bash
bash ml/scripts/run-collector.sh "$DATA_ROOT" spark
```

Nếu muốn tách riêng từng bước export, kiểm tra, train và xuất CSV, dùng khối dưới. Lần chạy sau ghi lại các file cùng tên trong `manual-live`.

```bash
mkdir -p ml/.artifacts/manual-live
export LIVE_OUT=ml/.artifacts/manual-live
.venv/bin/python -m cg_ml.training.export_gold --data-dir "$DATA_ROOT" --source live --out-dir "$LIVE_OUT" &&
.venv/bin/python -m cg_ml.training.check_data --features "$LIVE_OUT/gold_features.parquet" --source live &&
.venv/bin/python -m cg_ml.training.train --features "$LIVE_OUT/gold_features.parquet" --source live \
  --run-id live-local --out "$LIVE_OUT/forest.json" --no-mlflow
.venv/bin/python -m cg_ml.jobs.train_mllib --data-dir "$DATA_ROOT" --as-of "$AS_OF" \
  --live-only --no-mlflow --scores-out "$LIVE_OUT/kmeans.scores.csv" | tee "$LIVE_OUT/kmeans.json"
cat "$LIVE_OUT/forest.scores.csv"
cat "$LIVE_OUT/kmeans.scores.csv"
```

Để xuất cả hai nguồn và pump_cases, thay `--source live` bằng `--source all` và chọn thư mục mới. Để chỉ lấy lịch sử, dùng `--source binance_vision`. Nếu Gold chưa gắn nguồn, R5 đối chiếu từng phút với Silver theo mã, sàn và số giao dịch. Trường hợp nguồn lẫn hoặc số lượng lệch sẽ làm quá trình phục hồi dừng.

Snapshot hiện có 61 cửa sổ Binance live sau khi chọn cửa sổ 60 giây hoàn chỉnh. Kết quả và cờ bất thường phải đọc từ CSV của lần chạy mới. Cột `utc` dùng giờ UTC; cờ bất thường chưa xác nhận pump.

## MLS-08B · Train XGBoost và IsolationForest cho dashboard demo

Lựa chọn riêng khi đã có Parquet. Mở terminal mới và chạy mục C. Chế độ một ngày phục vụ demo, kết quả không phải đánh giá độc lập.

Registry `ml/.artifacts/mlflow.db` hiện chưa có version của `cg-pump-model-demo`. Muốn dùng trang model, chạy khối train dưới để đăng ký model rồi khởi động lại dashboard. Bản `--no-model` ở MLS-05 dùng được trước bước này.

```bash
.venv/bin/python -m cg_ml.training.check_data --features "$FEATURES" --events "$EVENTS" \
  --source binance_vision --split-mode single_day_demo &&
.venv/bin/python -m cg_ml.training.train --features "$FEATURES" --events "$EVENTS" \
  --exchange binance --source binance_vision --split-mode single_day_demo --run-id mls08-demo-local \
  --out ml/.artifacts/training-single-day.json
```

Với ít nhất 3 ngày sự kiện có thể sử dụng và đủ mẫu đối chứng, chạy đánh giá độc lập. Snapshot hiện tại chỉ có một ngày sự kiện có coverage nên chưa đạt điều kiện này. Hai lệnh nối bằng `&&` để dừng khi dữ liệu không đủ.

```bash
.venv/bin/python -m cg_ml.training.check_data --features "$FEATURES" --events "$EVENTS" \
  --source binance_vision --split-mode event_time &&
.venv/bin/python -m cg_ml.training.train --features "$FEATURES" --events "$EVENTS" \
  --source binance_vision --split-mode event_time --run-id mls08-event-time \
  --out ml/.artifacts/training-event-time.json
```

Mở [MLflow local](http://127.0.0.1:5050) bằng terminal riêng.

```bash
test -s ml/.artifacts/mlflow.db && .venv/bin/python -m mlflow ui --backend-store-uri "$CG_MLFLOW__TRACKING_URI" --host 127.0.0.1 --port 5050
```

## MLS-09 · Kiểm tra scoring và phiên bản model

| Model trong registry | Đầu ra |
|---|---|
| cg-pump-mllib | Spark GBT và metadata KMeans cho R4. |
| cg-pump-model-demo | XGBoost demo một ngày, mặc định của dashboard local. |
| cg-pump-model | XGBoost chia tập theo thời gian. |

Kiểm tra scoring local và khả năng tải lại đúng model. Bài Spark sử dụng registry SQLite riêng do test tạo.

```bash
.venv/bin/python -m pytest -q ml/tests/test_scoring.py serving/tests/test_model_dashboard.py
.venv/bin/python -m pytest -q ml/tests/test_train_mllib_spark.py -k registry_and_scoring
```

Đọc alias Spark từ registry R1. Lệnh chỉ đọc. Nhập URI do R1 cung cấp (endpoint local trong cấu hình nhóm); không dùng SQLite demo ở mục C.

```bash
printf 'MLflow URI của R1 > '
read -r R1_MLFLOW_URI
MLFLOW_TRACKING_URI="$R1_MLFLOW_URI" .venv/bin/python - <<'PY'
from mlflow import MlflowClient
from cryptoguard_common.config import load_config
name = load_config()["mllib"]["model_name"]
print(name, MlflowClient().get_registered_model(name).aliases)
PY
```

Với **dashboard demo XGBoost** đang chạy ở 8010, lấy điểm qua API. Nhập symbol có trong lần replay, ví dụ GTO-BTC.

```bash
printf 'Symbol trong replay > '
read -r SYMBOL
curl -fsSG http://127.0.0.1:8010/model/summary \
  --data-urlencode mode=replay --data-urlencode "replay_run_id=$REPLAY_ID"
curl -fsSG http://127.0.0.1:8010/model/scores \
  --data-urlencode mode=replay --data-urlencode "replay_run_id=$REPLAY_ID" --data-urlencode "symbol=$SYMBOL" --data-urlencode exchange=binance --data-urlencode limit=10
```

Với **Mongo thật** đã có feature replay và model XGBoost đã đăng ký, lệnh sau thay điểm cũ của đúng run. Bỏ qua nếu chỉ chạy demo bằng Mongo giả. Lệnh này không dùng champion Spark.

```bash
printf 'Run ID cần chấm lại trong Mongo > '
read -r MONGO_RUN
.venv/bin/python -m cg_serving.model_replay --run-id "$MONGO_RUN"
```

## MLS-10 · Báo cáo O6, dashboard O5/O7 và kiểm tra cuối

Xem báo cáo và slide có sẵn trong `ml/reports/`. Đây là bản đã lưu trước đó. Kết quả chạy mới ở MLS-06 nằm trong thư mục chỉ định bởi `--out-dir`.

```bash
.venv/bin/python -m http.server 8070 --bind 127.0.0.1 --directory ml/reports
```

Mở [báo cáo HTML](http://127.0.0.1:8070/R5_REPORT.html) hoặc [slide](http://127.0.0.1:8070/R5_SLIDES.html). Với dashboard Gold đang chạy ở 8010, mở [O5 thị trường](http://127.0.0.1:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/market) và [O7 chất lượng dữ liệu](http://127.0.0.1:8010/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/quality).

```bash
curl -fsSG http://127.0.0.1:8010/market/summary \
  --data-urlencode mode=replay --data-urlencode "replay_run_id=$REPLAY_ID"
curl -fsS http://127.0.0.1:8010/data-quality
curl -fsS http://127.0.0.1:8010/metrics
```

**Kiểm tra mã R5 trước khi push** từ terminal đã cài các gói đầu tài liệu. Nếu đã cài PySpark thì cần Java 17 cho nhóm test Spark. Đọc lý do skip ở cuối log.

```bash
.venv/bin/python -m ruff check ml serving
.venv/bin/python -m ruff format --check ml serving
.venv/bin/python -m pytest -q -rs ml/tests serving/tests contracts/tests
node --test serving/dashboard/test/*.test.mjs
```

Kiểm tra bắt buộc của repo. Nếu lint dừng trước test, dùng `make -k lint test` để xem cả hai kết quả:

```bash
make lint test
```

Makefile hiện kích hoạt `.venv`; bản activation còn trỏ Downloads có thể khiến Make chạy Python ngoài project. Các lệnh trực tiếp sau dùng đúng Python 3.11, kiểm tra toàn repo sau khi cài phụ thuộc test của batch và ingest:

```bash
.venv/bin/python -m pip install boto3 redis
.venv/bin/python -m ruff check .
.venv/bin/python -m ruff format --check .
export PYSPARK_SUBMIT_ARGS="--conf 'spark.executorEnv.PYTHONPATH=$PWD/libs/common/src:$PWD/batch/src' pyspark-shell"
.venv/bin/python -m pytest -q -rs
```

Cấu hình executor ở trên giúp Spark worker tìm thư viện chung ngay cả khi fixture test batch ghi đè `PYTHONPATH` của driver.

Kết quả mới sau triển khai retrain và tổ chức thư mục được ghi trong [báo cáo retrain](../reports/RETRAIN-2026-12-22.md). Lint/format R5 và 26 test JavaScript đạt; bảy test Spark gồm registry và comparison đã qua khi được phép mở socket local. `make lint test` vẫn dừng ở hai lỗi lint ngoài R5 (`ingest/src/replay/inject.py`, `ingest/tests/test_collectors.py`).

Smoke với `data/gold` qua TestClient/mongomock đạt: các route kiểm tra trả HTTP 200, alert/ví validate contract và replay tách khỏi live. Model chưa có version nên smoke này chỉ xác nhận đường rule/API, chưa xác nhận model hay SLA trên kind. Các khối Bash đã được kiểm tra cú pháp và các đường dẫn test/script trong repo đều tồn tại.

Không tự sửa file ngoài vai trò hoặc đổi contract để vượt các lỗi này. Trạng thái nghiệm thu còn phụ thuộc nhóm: [TASK_STATUS.md](TASK_STATUS.md). MLS-06 cần replay R2/R3 thật, MLS-08 cần thêm event days, MLS-09 cần tích hợp DET-11, MLS-10 cần so sánh cùng tập đánh giá và tổng hợp đầu vào R1–R4.

## Retrain · GBT và KMeans trên Parquet local

Chạy trọn phần R5, có comparison cùng holdout và registry local riêng:

```bash
bash ml/scripts/retrain-local.sh "$DATA_ROOT"
```

Chi tiết và kết quả: [MLLIB_RETRAIN.md](MLLIB_RETRAIN.md), [báo cáo mới](../reports/RETRAIN-2026-12-22.md). Các bước thủ công bên dưới vẫn dùng `collector.db` như cũ.

Dùng `cg_ml.jobs.train_mllib` để huấn luyện lại từ đầu. Mặc định đọc 14 ngày đến hết ngày AS_OF, bổ sung tối đa 7 ngày pump lịch sử có dữ liệu, giữ 3 ngày cuối làm holdout và loại 30 phút sát mốc chia. GBT học từ các phút có nhãn. Dữ liệu live chưa xác minh không tự động thành nhãn âm.

### Bước 1. Chỉ tính kết quả, bỏ qua MLflow

```bash
set -o pipefail
.venv/bin/python -m cg_ml.jobs.train_mllib --data-dir "$DATA_ROOT" --as-of "$AS_OF" \
  --no-mlflow | tee ml/.artifacts/retrain-offline.json
```

### Bước 2. Lưu model vào MLflow local và kiểm tra quyết định

Chạy thẳng bước 2 nếu muốn lưu model. Không cần chạy bước 1 trước. Biến URI dưới đây chỉ áp dụng cho lệnh Spark để tránh ghi nhầm sang database demo.

```bash
set -o pipefail
MLFLOW_TRACKING_URI="$SPARK_DB" .venv/bin/python -m cg_ml.jobs.train_mllib \
  --data-dir "$DATA_ROOT" --as-of "$AS_OF" --dry-run \
  | tee ml/.artifacts/retrain_result.json
```

```bash
.venv/bin/python - <<'PY'
import json
from pathlib import Path
d = json.loads(Path("ml/.artifacts/retrain_result.json").read_text())
print("Model", d["kind"], "Date", d["as_of"])
for k in ("train_rows","kmeans_train_rows","test_rows","real_test_events","live_alerts","event_recall","pr_auc"):
    print(k, d["metrics"].get(k))
print("Gate", d["absolute_gate"])
print("MLflow", d.get("mlflow"))
PY
```

Đọc số dòng, số sự kiện holdout và cảnh báo từ JSON của lần chạy. `absolute_gate.passed=false` cần đọc lý do trong kết quả đánh giá. Khi có GBT, `--dry-run` vẫn đăng ký phiên bản challenger. Bản chạy local có `--data-dir` luôn khóa việc thay champion. Nếu chỉ fit được KMeans, MLflow lưu run chẩn đoán và không đăng ký phiên bản GBT.

### Bước 3. Xem phiên bản và mở giao diện

```bash
test -s ml/.artifacts/collector.db && MLFLOW_TRACKING_URI="$SPARK_DB" .venv/bin/python - <<'PY'
from mlflow import MlflowClient
client = MlflowClient()
for m in client.search_registered_models():
    print(m.name, m.aliases)
    for v in client.search_model_versions("name='" + m.name + "'"):
        print(v.version, v.run_id)
PY
```

```bash
test -s ml/.artifacts/collector.db && .venv/bin/python -m mlflow ui \
  --backend-store-uri "$SPARK_DB" --host 127.0.0.1 --port 5001
```

Mở [MLflow Spark](http://127.0.0.1:5001). Xem Experiments, chọn `cg-pump-mllib`, rồi kiểm tra Metrics, Artifacts và Models. Giữ cả SQLite lẫn thư mục artifact trong `mlruns/` hoặc vị trí được ghi trong run. Khi chuyển thư mục, đường dẫn artifact cũ có thể cần điều chỉnh.

### Bước 4. Kiểm thử và retrain trên hạ tầng nhóm



**Kiểm thử local với dữ liệu dựng.** Cần Java 17 và Python 3.11. Nếu máy có nhiều JDK, trỏ JAVA_HOME đến JDK 17 trước khi chạy.

```bash
java -version
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
.venv/bin/python -m pytest -q ml/tests/test_mllib_spec.py ml/tests/test_train_mllib_spark.py ingest/tests/test_inject.py
```

Hoặc dùng `make test-mllib` nếu có Docker. Bài registry SQLite cần MLflow và SQLAlchemy nên có thể bị bỏ qua trong môi trường Docker này.

**Train từ Gold thật.** Chạy ở máy có Spark, Iceberg, JAR và quyền truy cập MinIO/Postgres của nhóm. Dùng một ngày UTC có dữ liệu. Chọn một trong hai chế độ.

```bash
unset SPARK_LOCAL_IP
printf "Ngày kết thúc YYYY-MM-DD > "
read -r CLUSTER_DATE
.venv/bin/python -m cg_ml.jobs.train_mllib --as-of "$CLUSTER_DATE" --no-mlflow
```

Để ghi MLflow của R1 nhưng giữ nguyên champion, dùng lệnh sau trong cùng terminal. Kiểm tra cổng MLflow của nhóm.

```bash
printf 'MLflow URI của R1 > '
read -r R1_MLFLOW_URI
MLFLOW_TRACKING_URI="$R1_MLFLOW_URI" .venv/bin/python -m cg_ml.jobs.train_mllib --as-of "$CLUSTER_DATE" --dry-run
```

Thêm `--synthetic s3a://cg-lake/tmp/ml/synthetic/<run>` nếu R2 đã xuất đúng thư mục, thay `<run>` trước khi dùng. MLlib tự đọc Gold. Cửa sổ mặc định 14 ngày, holdout 3 ngày, loại 30 phút sát mốc chia. Khi thiếu một lớp, job có thể chỉ ghi chẩn đoán KMeans. Khi có GBT, dry-run vẫn đăng ký challenger.

**Qua Airflow trên kind.** Sau khi R1 chuẩn bị cluster, build image từ gốc repo khi code thay đổi.

```bash
kubectl config current-context
make image-batch image-mltrain
kubectl -n cg-batch get sparkapplications
```

Mở [Airflow](http://localhost:30808), chọn `ml_retrain_daily` → Trigger. Thay ngày ví dụ bằng ngày có dữ liệu.

```json
{"as_of":"2026-12-08","synthetic":[],"dry_run":true}
```

Lịch DAG là `30 3 * * *` theo múi giờ Airflow khi DAG đã được bật. Mặc định `dry_run=true`. Kiểm tra ở [MLflow của R1](http://localhost:30500), model `cg-pump-mllib`. Chỉ đặt `dry_run=false` khi muốn cho phép thăng hạng nếu qua ngưỡng. Thay đổi tham số khi Trigger chỉ áp dụng cho lần chạy đó. Không chạy CLI và DAG cùng lúc với quyền đổi alias.

## Phụ lục · Lệnh vận hành theo nhu cầu

### Ghi replay Gold vào Mongo và kiểm tra API

Cần Gold đầy đủ cùng Mongo đúng môi trường. Mỗi lần ghi dùng mã replay riêng để tách các đợt đánh giá. Lệnh này tạo alert/case trong Mongo và ghi kết quả O6 lên MLflow local.

```bash
export MONGO_RUN="r5-gold-$(date -u +%Y%m%dT%H%M%SZ)"
.venv/bin/python -m cg_ml.evaluation.attached --data-dir "$FULL_ROOT" --run-id "$MONGO_RUN" \
  --out-dir "ml/.artifacts/$MONGO_RUN" --mongo --mlflow
```

Kiểm tra replay cục bộ trong tab khác khi dashboard 8010 đang chạy. Chạy lại mục C trước.

```bash
export DEMO=http://127.0.0.1:8010
curl -fsS "$DEMO/health"
curl -fsS "$DEMO/settings"
curl -fsSG "$DEMO/alerts" --data-urlencode mode=replay --data-urlencode "replay_run_id=$REPLAY_ID" --data-urlencode limit=10
curl -fsSG "$DEMO/cases" --data-urlencode mode=replay --data-urlencode "replay_run_id=$REPLAY_ID"
curl -fsSG "$DEMO/symbols/GTO-BTC/features" --data-urlencode mode=replay --data-urlencode "replay_run_id=$REPLAY_ID" --data-urlencode exchange=binance --data-urlencode limit=20
.venv/bin/python -m cg_ml.evaluation.smoke --data-dir "$FULL_ROOT" --out ml/.artifacts/dashboard-smoke.json
```

### Export từ Iceberg của R4

Dùng terminal riêng đã cấu hình JAR, catalog và MinIO. Nhập một ngày có dữ liệu trong bảng đã giới hạn symbol theo `config/local.yaml`. Muốn xuất kèm pump_cases, đổi sang `--source all`.

```bash
unset SPARK_LOCAL_IP
printf 'Ngày UTC có dữ liệu YYYY-MM-DD > '
read -r EXPORT_DATE
.venv/bin/python -m cg_ml.training.export_gold --from "$EXPORT_DATE" --to "$EXPORT_DATE" \
  --exchange binance --source live --out-dir ml/.artifacts/iceberg-live
```

### Triển khai và quan sát trên kind

Các bước này thay đổi hạ tầng. Chỉ thực hiện khi bạn phụ trách cluster và cần triển khai. Kiểm tra context trước. Nếu hạ tầng đã sẵn sàng, chỉ cần kiểm tra trạng thái và log.

```bash
docker info
kind get clusters
kubectl config current-context
make status
```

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

Khi cần truy cập API cluster từ host, dành riêng cổng 8000 cho port-forward.

```bash
kubectl port-forward -n cg-serving svc/cg-api 8000:8000
```

```bash
kubectl -n cg-serving logs deployment/cg-api --tail=100
kubectl -n cg-serving logs deployment/cg-sink-live --tail=100
kubectl -n cg-serving logs deployment/cg-sink-replay --tail=100
kubectl -n cg-batch get sparkapplications
```

Cần Prometheus Operator và ServiceMonitor CRD. Khi được phân công cài monitoring, dùng các lệnh sau và import `serving/grafana/cryptoguard-r5.json` tại [Grafana](http://127.0.0.1:30300).

```bash
make up-monitoring
kubectl apply -f serving/k8s/service-monitor.yaml
kubectl -n cg-serving get servicemonitor
curl -fsS http://127.0.0.1:8000/metrics
```

## Xử lý các lỗi đã gặp

| Triệu chứng | Kiểm tra và cách sửa |
|---|---|
| `No module named cg_ml` hoặc Python đang ở Anaconda | Chạy mục C từ gốc repo, sau đó dùng `.venv/bin/python`. Hai script trong repo tự đặt PYTHONPATH; lệnh thủ công cần mục C. |
| `No module named pyspark` | Dùng `.venv/bin/python -m pip install pyspark==3.5.3`. |
| `getSubject is supported only if a security manager is allowed` | Kiểm tra JAVA_HOME và dùng JDK 17. Cảnh báo hostname hay NativeCodeLoader riêng lẻ có thể vẫn xuất hiện dù Spark chạy thành công. |
| Thiếu `ml/scripts/run-collector.sh` hoặc exporter không nhận `--data-dir` | Kiểm tra đúng gốc repo; các file này đã có trong project hiện tại. |
| `.venv/bin/mlflow` trỏ về Downloads | Dùng `.venv/bin/python -m mlflow ui` như khối mở UI, bỏ qua launcher cũ. |
| Database trống | Kiểm tra đường dẫn bằng `ls -lh ml/.artifacts/*.db`. Spark dùng collector.db, demo dùng mlflow.db. Lần chạy --no-mlflow không ghi registry. |
| `Additional properties ... source` | Bản hiện tại đã bỏ metadata Gold `source` khi xuất message v1; nếu còn lỗi, kiểm tra đang dùng đúng code/package của project. |
| Spark `SocketException: Operation not permitted` | Môi trường sandbox không cho mở socket; chạy Spark local trong Terminal của máy đã cấu hình JDK 17. |
| Dashboard trống hoặc model unavailable | Kiểm tra có đủ bốn file Gold, chạy 08 rồi khởi động lại dashboard và giữ query mode=replay, replay_run_id đúng. |
| Port bận | Kiểm tra tiến trình bằng `lsof -nP -iTCP:5001 -sTCP:LISTEN`. Dừng tiến trình của bạn bằng Ctrl+C hoặc đổi cổng ở lệnh thủ công. |

Nếu chính `.venv/bin/python` đã hỏng, giữ lại môi trường cũ trước khi tạo môi trường mới. Chỉ chạy khi ở đúng gốc project, đã đóng các tiến trình dùng .venv và đã có Python 3.11. Rồi chạy lại phần cài thư viện trong mục B.

```bash
if [ -d .venv ] && ! .venv/bin/python -V; then
  mv .venv ".venv-backup-$(date +%Y%m%d-%H%M%S)" && python3.11 -m venv .venv
fi
```

### Tham khảo các cờ lệnh hiện có

```bash
for module in cg_ml.training.check_data cg_ml.training.export_gold cg_ml.training.train \
  cg_ml.jobs.train_mllib cg_ml.evaluation.attached cg_ml.evaluation.run cg_ml.evaluation.smoke \
  cg_serving.local_demo cg_serving.load_parquet cg_serving.sink cg_serving.model_replay cg_serving.export_edges
do
  .venv/bin/python -m "$module" --help
done
```
