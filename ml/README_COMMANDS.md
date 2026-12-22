# README — Toàn bộ lệnh MLS-01 đến MLS-10

Chạy từ **thư mục gốc BDS**, không chạy bên trong `ml/` hoặc `serving/`.
Python 3.11, `CG_PROFILE=local`; Kubernetes dùng kind, layout `single` hoặc `ha`, theo ADR-0007.
`open` và `open -a Docker` dùng trên macOS; trong WSL2 mở URL bằng trình duyệt Windows.
Các bước deploy là lệnh vận hành, không phải bằng chứng đã kiểm thử trên cluster.

## Mục lục

- [Chuẩn bị môi trường và dịch vụ](#chuan-bi)
- [MLS-01 — Protocol và dataset](#mls-01)
- [MLS-02 — Thiết kế và preview UI](#mls-02)
- [MLS-03 — Mongo và API](#mls-03)
- [MLS-04 — Sink live/replay](#mls-04)
- [MLS-05 — Feed và case](#mls-05)
- [MLS-06 — Đánh giá replay O6](#mls-06)
- [MLS-07 — Wallet và nạp Gold](#mls-07)
- [MLS-08 — Train IsolationForest với dataset hiện tại](#mls-08)
- [MLS-09 — Kiểm tra scoring và release](#mls-09)
- [MLS-10 — Báo cáo, thị trường và O7](#mls-10)
- [Grafana — Triển khai và mở dashboard](#grafana)
- [Tùy chọn — Retraining, MinIO, Job và Airflow](#retraining)
- [Kiểm thử và xử lý lỗi](#kiem-tra)

**Sau bàn giao R3 ngày 21/12/2026:** mã hỗ trợ replay BTC có manifest và model XGBoost ghim version.
Gold hiện có dùng được cho UI, O7/wallet, IsolationForest case study hoặc demo IF/XGBoost một ngày.
Replay thật cần manifest, feature và alert cùng run từ R2/R3; mã tải về chưa kèm những bằng chứng đó.
Retraining ứng viên và đánh giá model độc lập vẫn cần thêm dữ liệu. Không chạy mọi block như một script.

Các phần đã sẵn sàng chuyển review: [bàn giao MLS-01–05](reports/HANDOFF-MLS-01-05.vi.md)
và [MLS-07–10](reports/HANDOFF-MLS-07-10.vi.md).

<a id="chuan-bi"></a>

## Chuẩn bị môi trường và dịch vụ

### Chỉ cài một lần

Nếu chưa có `.venv`:

```bash
make dev-install
```

Cài dependencies vào đúng virtualenv:

```bash
.venv/bin/python -m pip install -r ml/requirements.txt -r serving/requirements-local.txt
```

### Chạy Python bằng lệnh chung

Các lệnh bên dưới dùng `bash ml/run.sh`: tự chọn `.venv/bin/python`, thêm source R5/common/detector/R2/batch
vào `PYTHONPATH` và chạy từ gốc BDS. **Không cần activate hoặc export lại trong terminal mới.**
Profile mặc định `local`; các override `CG_*` và Python path đã có vẫn được giữ.

```bash
bash ml/run.sh --version
bash ml/run.sh -c 'import cg_ml, cg_serving; print("R5 imports: OK")'
mkdir -p data/tmp data/retraining data/notebook-outputs
```

Python phải là **3.11.x**. Dùng `.venv/`, tránh nhầm với `venv/` cũ.
Nếu vẫn dùng trực tiếp `python -m ...`, cần kích hoạt và khai báo môi trường thủ công:

```bash
source .venv/bin/activate
export CG_PROFILE=local
export PYTHONPATH="$PWD/libs/common/src:$PWD/ml/src:$PWD/streaming/detector/src:$PWD/serving/src"
```

### Ghi MLflow local khi chưa dùng server của R1

Mặc định training/evaluation kết nối `http://localhost:30500`. Nếu dịch vụ này chưa sẵn sàng,
dùng SQLite trong **chính terminal chạy lệnh** để vẫn lưu được experiment, metric và model:

```bash
mkdir -p ml/.artifacts
export CG_MLFLOW__TRACKING_URI=sqlite:///ml/.artifacts/mlflow.db
export CG_SERVING__LOCAL_MODEL_TRACKING_URI="$CG_MLFLOW__TRACKING_URI"
bash ml/run.sh -c 'from cryptoguard_common.config import load_config; print(load_config()["mlflow"]["tracking_uri"])'
```

Kết quả kiểm tra phải là `sqlite:///ml/.artifacts/mlflow.db`. Sau đó chạy lại lệnh evaluation/training
muốn ghi MLflow và bỏ `--no-mlflow`. Terminal mới cần export lại. `local_export` chỉ xuất dữ liệu,
không ghi MLflow. Khi chuyển sang server R1, ghi đè hai biến URI bằng endpoint đã xác nhận hoạt động.

### Docker và cluster local

Trên Mac, nếu Docker Desktop chưa chạy:

```bash
open -a Docker
```

Đợi Docker khởi động xong rồi kiểm tra:

```bash
docker info
kind get clusters
kubectl config current-context
```

Nếu nền tảng chưa được R1 bật:

```bash
make up
make up-serving
make status
```

MLflow và monitoring chỉ cần khi dùng các phần tương ứng:

```bash
make image-mlflow
make up-mlflow
make up-monitoring
```

| Dịch vụ | Địa chỉ local mặc định |
|---|---|
| API/UI | http://127.0.0.1:8000 |
| Sink live metrics | http://127.0.0.1:8001/metrics |
| Sink replay metrics trên host | http://127.0.0.1:8002/metrics |
| Mongo | localhost:30017 |
| Kafka | localhost:32100 |
| MinIO | http://localhost:30900 |
| MLflow | http://localhost:30500 |
| Grafana | http://localhost:30300 |
| Airflow | http://localhost:30808 |

Các địa chỉ thực tế lấy từ config/env. Mỗi tiến trình API, sink, preview và port-forward dùng
terminal riêng, giữ terminal đó chạy. Các terminal chạy CLI dùng `bash ml/run.sh` như ví dụ bên dưới.

<a id="mls-01"></a>

## MLS-01 — Protocol và dataset

Đây là task chuẩn bị protocol, không có service riêng. Đọc protocol và kiểm tra gói nhãn/URL hiện có:

```bash
cat ml/README.md
bash ml/run.sh -m cg_ml.training.dataset_links --dataset-dir data/incoming
```

Nguồn dữ liệu hiện tại:

| Đường dẫn | Nội dung |
|---|---|
| `data/incoming/ground_truth.csv` | 314 nhãn sự kiện |
| `data/incoming/binance_vision_urls.csv` | Manifest URL, chưa phải giao dịch đã tải |
| `data/gold/` | Gold R4 sau khi chuyển ra ngoài thư mục gói cũ |
| `data/silver/` | Trades, minute price, labels và on-chain của R4 |
| `data/gold/pump_cases.parquet` | 318 vụ trong bảng Gold gốc; vẫn còn sau khi chuyển thư mục |
| `data/gold/symbol_features_1m.parquet` | Feature dùng trực tiếp cho training; CLI tự chọn Binance |
| `data/tmp/gold_features.parquet` | Bản Binance export cũ, có thể dùng nếu cần |
| `ml/evaluation/pump_events_candidates.csv` | 318 ứng viên từ Gold R4, còn chờ duyệt; không tự coi là cohort đã nghiệm thu |

Lệnh kiểm tra manifest không tải market data. Không tải toàn bộ URL vượt budget.
Protocol và ngày đối chứng cần R3/R4 duyệt; nhiều nhãn không đồng nghĩa có đủ feature để train.

<a id="mls-02"></a>

## MLS-02 — Thiết kế và preview UI

Đọc API và quyết định thiết kế:

```bash
cat serving/API.md
cat serving/dashboard/DECISIONS.md
```

Preview không cần Mongo/Kafka, giữ terminal này chạy:

```bash
bash ml/run.sh -m http.server 8765 --bind 127.0.0.1 --directory serving/dashboard
```

Mở bằng terminal khác:

```bash
open 'http://127.0.0.1:8765/index.html?demo=1#/overview'
```

`?demo=1` là dữ liệu giả. Static preview chưa có API `/settings` để cung cấp link Grafana.

<a id="mls-03"></a>

## MLS-03 — Mongo schema, indexes và API

Cần Mongo của cluster local đang chạy. Kiểm tra:

```bash
kubectl -n cg-serving get pods,svc
```

Tạo indexes, sau khi thành công thì chạy API trong cùng terminal:

```bash
bash ml/run.sh -m cg_serving.mongo_schema && \
  bash ml/run.sh -m uvicorn cg_serving.api:app --host 127.0.0.1 --port 8000
```

Giữ API chạy. Terminal khác kiểm tra:

```bash
curl -fsS http://127.0.0.1:8000/health
curl -fsS 'http://127.0.0.1:8000/alerts?limit=10' | bash ml/run.sh -m json.tool
open 'http://127.0.0.1:8000/docs'
```

`/health` chỉ xác nhận tiến trình; `/alerts` mới truy vấn Mongo. Danh sách rỗng hợp lệ khi chưa nạp alert.

<a id="mls-04"></a>

## MLS-04 — Sink Kafka → Mongo

**Terminal live:**

```bash
CG_SERVING__SINK_METRICS_PORT=8001 bash ml/run.sh -m cg_serving.sink --mode live
```

**Terminal replay:** dùng cổng khác để chạy đồng thời trên host.

```bash
CG_SERVING__SINK_METRICS_PORT=8002 bash ml/run.sh -m cg_serving.sink --mode replay
```

**Terminal kiểm tra:** gửi mẫu rồi đọc metrics và API.

```bash
make seed-samples
curl -fsS http://127.0.0.1:8001/metrics | rg '^cg_sink_'
curl -fsS http://127.0.0.1:8002/metrics | rg '^cg_sink_'
curl -fsS 'http://127.0.0.1:8000/alerts?limit=10' | bash ml/run.sh -m json.tool
```

Metrics chỉ có `HELP/TYPE` nghĩa là chưa có series theo topic trong tiến trình đó. Endpoint metrics
hoạt động chưa chứng minh Mongo đã nhận alert; xác nhận qua API. Seed là dữ liệu mẫu, không dùng làm O6 thật.

<a id="mls-05"></a>

## MLS-05 — Feed, tổng quan và case

Giữ API MLS-03 và sink MLS-04 chạy:

```bash
open 'http://127.0.0.1:8000/ui/index.html#/overview'
open 'http://127.0.0.1:8000/ui/index.html#/feed'
open 'http://127.0.0.1:8000/ui/index.html#/cases'
curl -fsS 'http://127.0.0.1:8000/cases?limit=10' | bash ml/run.sh -m json.tool
```

Chọn mode/run trên UI khi xem replay. Case có dữ liệu sau khi sink nhận alert.

<a id="mls-06"></a>

## MLS-06 — Đánh giá replay và báo cáo O6

### Replay BTC mới của R3 — báo cáo thử nghiệm riêng

Xem [bàn giao R3](../streaming/detector/report/HANDOFF_R3_MLS06.vi.html)
và [quy trình R2/R3/R4](R5_COMMANDS.md#replay-btc).
Chờ nhóm duyệt ADR-0010, nhãn và ngày đối chứng trước khi dùng làm bằng chứng chính thức.
R2 giữ nguyên cặp BTC; `quote_qty_usd` dùng giá đóng BTCUSDT của phút trước.
Gold cũ dùng chính sách khác nên không thay feature replay mới bằng Gold.

Trước khi chấm: producer ghi xong, Flink `FINISHED`, sink replay đã ghi hết **cả hai topic**.
Manifest đầu vào và độ phủ feature không chứng minh sink đã nhận đủ alert.
Mỗi lần replay dùng run ID mới; lấy cùng run cho manifest, JSONL và Mongo.
Đặt các biến dưới thành giá trị thật, không chép run ID trên tài liệu làm dữ liệu local:

```bash
export R5_EVENTS='ml/evaluation/pump_events_candidates.csv'
export REPLAY_RUN_ID='THAY_RUN_ID_THUC_TE'
export MANIFEST="data/tmp/$REPLAY_RUN_ID.json"
export R5_DAYS_COVERED=6
```

`6` chỉ đúng cho ví dụ R3: 2 symbol × 3 ngày đầy đủ. Bộ khác phải tính lại từ manifest.
CSV ứng viên cần được duyệt; giữ các nhãn cùng cặp để kiểm tra ngày đối chứng ngoài ±2 ngày.
Đọc bằng chứng từ Mongo thật:

```bash
bash ml/run.sh -m cg_ml.evaluation.run \
  --events "${R5_EVENTS:?}" --btc-manifest "${MANIFEST:?}" \
  --mongo --run-id "${REPLAY_RUN_ID:?}" --days-covered "${R5_DAYS_COVERED:?}" \
  --version pump-v2-e10-weighted --out-dir ml/.artifacts/replay-evaluation
```

`--version` phải khớp `rule_version` thực tế; chạy V1 thì dùng `pump-v1`.
Weighted vẫn là tùy chọn của R3, không tự đổi mặc định detector.
Đối chiếu bằng JSONL message v1 đã xuất đủ từ cùng run:

```bash
bash ml/run.sh -m cg_ml.evaluation.run \
  --events "${R5_EVENTS:?}" --btc-manifest "${MANIFEST:?}" \
  --alerts-file "${R5_ALERTS:?Đặt đường dẫn JSONL alert}" \
  --features-file "${R5_FEATURES:?Đặt đường dẫn JSONL feature}" \
  --run-id "${REPLAY_RUN_ID:?}" --days-covered "${R5_DAYS_COVERED:?}" \
  --version pump-v2-e10-weighted --no-mlflow \
  --out-dir ml/.artifacts/replay-evaluation
```

CLI đối soát số trade, volume USD, cửa sổ, symbol/ngày và run ID trước khi chấm.
Metric BTC chỉ tính pump **Binance**; bỏ `ALL` và `DUMP_PHASE`. Mọi bản ghi vẫn giữ trong nguồn.
Report MD/JSON và receipt MLflow nằm trong thư mục con `btc-previous-closed-1m-v1`:

```bash
ls -lh ml/.artifacts/replay-evaluation/btc-previous-closed-1m-v1
cat "ml/.artifacts/replay-evaluation/btc-previous-closed-1m-v1/$REPLAY_RUN_ID.tracking.json"
```

MLflow bật mặc định. Receipt `status=logged` ghi `mlflow_run_id` và `experiment_id` sau khi lưu
metrics/artifact thành công. `failed`, `unavailable` hoặc `skipped` chưa đạt tiêu chí MLflow MLS-06;
report local vẫn được giữ. Có thể dùng SQLite local như [sổ lệnh](R5_COMMANDS.md#2-thiết-lập-trong-mỗi-terminal-r5).
Kết quả BTC giữ `scope=experimental_btc_replay`, tách khỏi O6 USD.

### Replay strict USD mặc định

Chỉ dùng nhãn quote USD đã kiểm tra coverage; không đổi nhãn BTC thành USDT:

```bash
bash ml/run.sh -m cg_ml.evaluation.run \
  --events "${R5_USD_EVENTS:?CSV nhãn USD đã duyệt}" \
  --mongo --run-id "${REPLAY_RUN_ID:?}" --days-covered "${R5_DAYS_COVERED:?}" \
  --version pump-v1 --out-dir ml/.artifacts/replay-evaluation
```

Với JSONL, thay `--mongo` bằng `--alerts-file "$R5_ALERTS"`.
Riêng strict USD có thể thay `--days-covered` bằng `--features-file` JSONL/Parquet có
`replay_run_id` đúng run để đếm ngày-symbol có feature đầy đủ và baseline.
Đó là ngày có quan sát, chưa chứng minh đủ 24 giờ; báo cáo ghi rõ phạm vi mẫu số.
BTC luôn cần manifest, JSONL hoặc Mongo và `--days-covered` để đối soát toàn run.

<a id="mls-07"></a>

## MLS-07 — Nạp Gold, wallet risk và graph

Dùng đúng thư mục dataset hiện có; lệnh nạp wallet, feature và O7 vào Mongo theo khóa upsert:

```bash
bash ml/run.sh -m cg_serving.load_parquet \
  --dir data/gold \
  --min-risk 0.01
```

Gói này có 629 ví đạt ngưỡng 0.01 và 19 bản ghi O7. Lệnh không sinh alert/nhãn/model hoặc nạp cạnh graph.
Thay địa chỉ ví thực tế, dạng `0x` + 40 ký tự hex viết thường:

```bash
CG_R5_WALLET='DIA_CHI_VI_THUC_TE'
curl -fsS "http://127.0.0.1:8000/wallets/$CG_R5_WALLET/risk" | bash ml/run.sh -m json.tool
curl -fsS "http://127.0.0.1:8000/wallets/$CG_R5_WALLET/graph?hops=3" | bash ml/run.sh -m json.tool
open "http://127.0.0.1:8000/ui/index.html#/wallets/$CG_R5_WALLET"
```

404 nghĩa là thiếu bản ghi, không kết luận ví sạch. Đường đi graph cần cạnh đã nạp từ R4;
chỉ có `wallet_edges.parquet` trên đĩa chưa làm graph có dữ liệu trong Mongo.

<a id="mls-08"></a>

## MLS-08 — Training

### Dataset hiện tại: IsolationForest riêng

Chọn phần này khi chỉ có dữ liệu R4 hiện tại. Kiểm tra trước khi train:

```bash
bash ml/run.sh -m cg_ml.training.check_data \
  --features data/gold/symbol_features_1m.parquet \
  --events data/incoming/ground_truth.csv \
  --model isolation-forest --symbol GTO-BTC \
  --event-id GTO-BTC:binance:1604419200000000
```

Train offline, không cần Mongo/MLflow:

```bash
bash ml/run.sh -m cg_ml.training.train \
  --features data/gold/symbol_features_1m.parquet \
  --events data/incoming/ground_truth.csv \
  --model isolation-forest --symbol GTO-BTC \
  --event-id GTO-BTC:binance:1604419200000000 \
  --register never --no-mlflow \
  --out data/notebook-outputs/isolation-forest-case-study/report.json
```

Train dùng 742 cửa sổ ngày 28/10–02/11/2020; test giữ 227 cửa sổ ngày 03/11/2020.
Tổng nằm trong budget 7 ngày. Ngưỡng lấy từ train, không chọn theo test; luôn `conclusive=false`.
Model case study không đăng ký `cg-pump-model` hoặc phát hành vào detector.

```bash
cat data/notebook-outputs/isolation-forest-case-study/report.md
ls -lh data/notebook-outputs/isolation-forest-case-study
```

Artifacts: `report.json`, `report.md`, `report.model.joblib`, `report.scores.csv`.
Muốn log experiment/model artifact lên MLflow đang chạy, chạy lại lệnh train và bỏ `--no-mlflow`.
Đây là raw anomaly score, không phải xác suất của XGBoost.

Các lệnh train ở trên đọc trực tiếp `data/gold/symbol_features_1m.parquet`, không cần export lại.
Nếu muốn tạo bản Binance và pump_cases theo layout cũ để chia sẻ:

```bash
bash ml/run.sh -m cg_ml.training.local_export \
  --gold data/gold --out-dir data/tmp
```

### Chế độ đầy đủ: chỉ khi có đủ dữ liệu

Cần ≥3 ngày pump có feature để split; đăng ký mặc định cần ≥5 vụ test.
Dataset hiện tại chưa đạt. Khi R4 có cohort đủ dữ liệu:

```bash
bash ml/run.sh -m cg_ml.training.check_data \
  --features data/gold/symbol_features_1m.parquet --events data/incoming/ground_truth.csv \
  --split-mode event_time

bash ml/run.sh -m cg_ml.training.train \
  --features data/gold/symbol_features_1m.parquet --events data/incoming/ground_truth.csv \
  --model both --split-mode event_time --register auto --out data/notebook-outputs/training.json
```

Có thể thay `--events` bằng `--dataset-dir data/incoming` để kiểm manifest và lưu nguồn gói trong report.
Ở chế độ `both`, thêm `--no-mlflow` chỉ lưu báo cáo, không giữ binary. `--register never` tắt đăng ký.
Không dùng `--register always` để ép case study thành ứng viên.

### Demo IF + XGBoost trên một ngày hiện có

Nếu chỉ cần demo giao diện model, có thể chạy `--model both --split-mode single_day_demo`
với cùng đường dẫn Gold và nhãn. XGBoost được đo trên sự kiện đã học, luôn `conclusive=false`.
Khi bật MLflow, model demo đăng ký riêng `cg-pump-model-demo`; không thay `cg-pump-model`.
Chế độ IF case study ở trên và demo một ngày có phạm vi đánh giá khác nhau, không cộng kết quả.

<a id="mls-09"></a>

## MLS-09 — Scoring, parity và release

Kiểm tra lưu/nạp IF và giao diện scoring XGBoost bằng fixture test:

```bash
bash ml/run.sh -m pytest -q ml/tests/test_case_study.py ml/tests/test_scoring.py
```

**IsolationForest case study:** đọc score/report đã lưu ở MLS-08. Scorer DET-11 hiện tại nhận XGBoost;
không dùng `scoring --promote` hoặc worker release cho model IF case study. R3 cần phối hợp nếu đổi giao diện model.

**Ứng viên XGBoost từ worker:** chỉ sau khi nhóm duyệt báo cáo thật và trạng thái `AWAITING_REVIEW`:

```bash
CG_ML_RUN_KEY=$(bash ml/run.sh -c 'import json; print(json.load(open("data/retraining/online-result.json"))["_id"])')
bash ml/run.sh -m cg_ml.retraining.release --run-key "$CG_ML_RUN_KEY" --approve
```

Với Job/Airflow, lấy `_id` đúng run từ `/retraining/runs`. Release kiểm tra champion chưa đổi từ lúc so sánh.
Train thủ công hoặc rollback về **version XGBoost đã được nhóm duyệt**:

```bash
bash ml/run.sh -m cg_ml.scoring --promote VERSION_DA_DUYET
```

R3 mới đã có `detector.model_scoring`: nạp model **ghim tên/version nguyên** lúc worker khởi động.
Không tự reload champion trong job đang chạy; đổi pin cần run mới và khởi động lại job.
Sau khi model đã được nhóm duyệt, đặt cấu hình trong terminal chạy detector:

```bash
export CG_DETECTOR__PIPELINE=v2 CG_DETECTOR__V2__MODEL=true
export CG_DETECTOR__MODEL_EXCHANGE=binance
export CG_DETECTOR__MODEL_VERSION="${R5_MODEL_PIN:?Ví dụ tên/version đã tồn tại trong registry}"
```

Worker cần image tùy chọn `detector-r5` và MLflow local truy cập được; xem
[R3 Optional R5 scoring](../streaming/detector/README.md#optional-r5-scoring).
Model demo chỉ dùng replay; IF case study không dùng giao diện XGBoost này.

<a id="mls-10"></a>

## MLS-10 — Báo cáo, thị trường và O7

Với dữ liệu hiện tại, nạp Gold theo MLS-07 rồi mở:

```bash
open 'http://127.0.0.1:8000/ui/index.html#/market'
open 'http://127.0.0.1:8000/ui/index.html#/quality'
curl -fsS http://127.0.0.1:8000/data-quality | bash ml/run.sh -m json.tool
cat data/notebook-outputs/isolation-forest-case-study/report.md
```

Report case study là kết quả thử nghiệm trên một vụ; không thay báo cáo replay nhiều vụ.
O6 cuối dùng lệnh MLS-06, run mới cho từng phiên bản, trên cùng cohort/đối chứng/chính sách USD.
So sánh theo `scope`, `params`, danh sách vụ và hash đầu vào; không trộn Gold, BTC và strict USD.
Chỉ nhận nghiệm thu MLflow khi receipt `logged` và run/artifact tương ứng tồn tại.

**Khi có model XGBoost đã đăng ký và feature replay thật trong Mongo:** chuẩn bị score/catalog cho Grafana:

```bash
bash ml/run.sh -m cg_serving.model_replay --run-id RUN_ID_THUC_TE
curl -fsS http://127.0.0.1:8000/retraining/runs | bash ml/run.sh -m json.tool
curl -fsS http://127.0.0.1:8000/metrics | rg '^cg_(model|retraining)_'
```

`model_replay` không đọc binary IF case study. Grafana không tự nhập report local của MLS-08,
không train model và không chứng minh version nào đang chạy trong detector.

<a id="grafana"></a>

## Grafana — Triển khai metrics và mở dashboard

Prometheus cần scrape API trong kind. Phần này deploy API/sink; không cần chạy thêm sink trên host
đồng thời với sink trong pod để kiểm thử cùng một consumer group.

```bash
make up-monitoring
make image-serving
kubectl apply -f serving/k8s/local.yaml
kubectl apply -f serving/k8s/service-monitor.yaml
kubectl -n cg-serving rollout status deployment/cg-api --timeout=120s
make dashboards
python serving/grafana/build_model_dashboard.py
python serving/grafana/provision.py | kubectl apply -f -
```

Mở Grafana và dashboard Models trên Mac:

```bash
open 'http://localhost:30300'
open 'http://localhost:30300/d/cryptoguard-r5-model/cryptoguard-models'
open 'http://localhost:30500'
```

URL web tương ứng: [Grafana](http://localhost:30300),
[Models/retraining](http://localhost:30300/d/cryptoguard-r5-model/cryptoguard-models),
[MLflow](http://localhost:30500).
Chọn sẵn replay run có dữ liệu bằng:

```bash
open 'http://localhost:30300/d/cryptoguard-r5-model/cryptoguard-models?var-run=RUN_ID_THUC_TE'
```

Kiểm tra:

```bash
curl -fsS http://localhost:30300/api/health
kubectl -n cg-monitoring get configmap cg-r5-model-dashboard
```

Nếu dùng API trong kind thay cho API host, dừng API host đang chiếm 8000 rồi port-forward ở terminal riêng:

```bash
kubectl -n cg-serving port-forward svc/cg-api 8000:8000
```

Dashboard trống khi chưa có catalog model/retraining đã lưu; import dashboard không tự tạo dữ liệu.

<a id="retraining"></a>

## Tùy chọn — Retraining, MinIO, Kubernetes Job và Airflow

**Chưa chạy được với dataset hiện tại:** cần coverage đã duyệt và đủ sự kiện theo policy đầy đủ.
Đây là luồng `cg_ml.retraining`; CLI `cg_ml.retrain --incoming ... --mode both` đã bỏ.
Định dạng coverage, policy và điểm nối R4 xem [RETRAINING.md](RETRAINING.md).
Các placeholder revision/URI phải thay bằng giá trị thật; không tạo coverage giả để vượt gate.

### Snapshot và worker host

```bash
bash ml/run.sh -m cg_ml.retraining.snapshot \
  --features data/gold/symbol_features_1m.parquet \
  --events data/incoming/ground_truth.csv \
  --coverage data/tmp/reviewed_coverage.json \
  --source-revision R4_GOLD_AND_LABEL_REVISION \
  > data/retraining/snapshot-local.json

CG_ML_LOCAL_SNAPSHOT=$(bash ml/run.sh -c 'import json; print(json.load(open("data/retraining/snapshot-local.json"))["uri"])')
```

Worker offline, chỉ report/state, không giữ binary của luồng đầy đủ:

```bash
bash ml/run.sh -m cg_ml.retraining.pipeline --snapshot "$CG_ML_LOCAL_SNAPSHOT" --offline \
  --out data/retraining/offline-result.json
```

Hoặc online, cần Mongo và MLflow:

```bash
bash ml/run.sh -m cg_ml.retraining.pipeline --snapshot "$CG_ML_LOCAL_SNAPSHOT" \
  --out data/retraining/online-result.json
```

`SKIPPED` có lý do là kết quả hợp lệ; `AWAITING_REVIEW` chưa phải champion. Worker không tự phát hành.

### Publish snapshot lên MinIO local

R1 cung cấp `.env.ml-storage` ngoài git, chỉ chứa `CG_STORAGE__ACCESS_KEY` và
`CG_STORAGE__SECRET_KEY` giới hạn quyền vào prefix R5:

```bash
set -a
source .env.ml-storage
set +a

bash ml/run.sh -m cg_ml.retraining.snapshot \
  --features data/gold/symbol_features_1m.parquet \
  --events data/incoming/ground_truth.csv \
  --coverage data/tmp/reviewed_coverage.json \
  --source-revision R4_GOLD_AND_LABEL_REVISION --publish \
  > data/retraining/snapshot-minio.json

CG_ML_S3_SNAPSHOT=$(bash ml/run.sh -c 'import json; print(json.load(open("data/retraining/snapshot-minio.json"))["uri"])')
```

### Kubernetes Job

Sau khi MinIO snapshot và credentials ở trên đã sẵn sàng:

```bash
docker build -f ml/Dockerfile -t cg-ml:dev .
kind load docker-image cg-ml:dev --name cryptoguard
kubectl apply -f ml/k8s/local.yaml
kubectl -n cg-serving create secret generic cg-ml-storage \
  --from-env-file=.env.ml-storage --dry-run=client -o yaml | kubectl apply -f -
bash ml/run.sh -m cg_ml.retraining.orchestration --snapshot "$CG_ML_S3_SNAPSHOT" > data/retraining/job.json
kubectl apply -f data/retraining/job.json
CG_ML_JOB_NAME=$(bash ml/run.sh -c 'import json; print(json.load(open("data/retraining/job.json"))["metadata"]["name"])')
kubectl -n cg-serving logs -f "job/$CG_ML_JOB_NAME"
```

Khi lỗi:

```bash
kubectl -n cg-serving describe job "$CG_ML_JOB_NAME"
kubectl -n cg-serving get events --sort-by=.metadata.creationTimestamp
```

Không dùng đường dẫn local host cho pod. Chỉ xóa/retry đúng Job đã kết thúc và đã đối soát;
không xóa lock đang được dùng. Host worker cũng nhận URI MinIO qua `--snapshot`.

### Airflow

Nếu R4/R1 chưa build/bật nền batch:

```bash
make image-batch
make image-airflow
make up-batch
```

Sau khi image ML, snapshot MinIO, credentials và RBAC đã sẵn sàng:

```bash
docker build -f ml/airflow/Dockerfile -t cg-airflow:retraining .
kind load docker-image cg-airflow:retraining --name cryptoguard
helm upgrade --install airflow apache-airflow/airflow \
  --version 1.16.0 -n cg-batch \
  -f infra/helm-values/airflow.local.yaml \
  -f batch/airflow/airflow.cg-env.local.yaml \
  -f ml/airflow/r5.values.yaml --wait --timeout 15m
kubectl -n cg-batch exec airflow-scheduler-0 -c scheduler -- airflow dags list-import-errors
kubectl -n cg-batch exec airflow-scheduler-0 -c scheduler -- airflow dags unpause retrain_pump_model
```

R4 nối `snapshot_operator(...)` sau Gold **và** label review; chỉ unpause chưa nối được producer.
Trigger thủ công đúng snapshot:

```bash
CG_ML_DAG_CONF=$(bash ml/run.sh -c 'import json,sys; print(json.dumps({"snapshot_uri": sys.argv[1]}))' "$CG_ML_S3_SNAPSHOT")
kubectl -n cg-batch exec airflow-scheduler-0 -c scheduler -- \
  airflow dags trigger retrain_pump_model --conf "$CG_ML_DAG_CONF"
kubectl -n cg-batch exec airflow-scheduler-0 -c scheduler -- airflow dags list-runs -d retrain_pump_model
```

Tạm dừng lịch:

```bash
kubectl -n cg-batch exec airflow-scheduler-0 -c scheduler -- airflow dags pause retrain_pump_model
```

<a id="kiem-tra"></a>

## Kiểm thử và xử lý lỗi

### MLflow retry `RemoteDisconnected` hoặc `Empty reply from server`

Kiểm tra URI thực tế và phản hồi server:

```bash
bash ml/run.sh -c 'from cryptoguard_common.config import load_config; print(load_config()["mlflow"]["tracking_uri"])'
curl --noproxy '*' --max-time 5 -i http://127.0.0.1:30500/health
```

Cổng Docker đang mở không chứng minh MLflow phía sau đã hoạt động. Nếu `/health` không phản hồi,
nhấn Ctrl+C để dừng lần retry hiện tại. Dùng khối SQLite local ở phần chuẩn bị rồi chạy lại lệnh,
hoặc nhờ R1 kiểm tra dịch vụ MLflow trên kind. Không cần train/tải lại dữ liệu chỉ để kiểm tra cổng.
`--no-mlflow` cho phép chỉ ghi report local, nhưng không đạt tiêu chí lưu MLflow của MLS-06.

### Kiểm thử

```bash
bash ml/run.sh -m pytest -q ml/tests serving/tests
node --test serving/dashboard/test
make lint test
```

Help của các CLI:

```bash
bash ml/run.sh -m cg_ml.training.dataset_links --help
bash ml/run.sh -m cg_ml.training.check_data --help
bash ml/run.sh -m cg_ml.training.train --help
bash ml/run.sh -m cg_ml.evaluation.run --help
bash ml/run.sh -m cg_ml.retraining.snapshot --help
bash ml/run.sh -m cg_ml.retraining.pipeline --help
bash ml/run.sh -m cg_ml.retraining.orchestration --help
bash ml/run.sh -m cg_ml.retraining.release --help
bash ml/run.sh -m cg_ml.scoring --help
bash ml/run.sh -m cg_serving.sink --help
bash ml/run.sh -m cg_serving.load_parquet --help
bash ml/run.sh -m cg_serving.model_replay --help
```

### `No module named cg_serving`, `cg_ml` hoặc `detector`

Từ gốc BDS, đổi `python -m ...` thành `bash ml/run.sh -m ...`. Script tự chọn đúng interpreter/source.
Nếu thiếu pandas, cài requirements vào `.venv` như phần chuẩn bị.
Nếu dùng Python trực tiếp, chạy block môi trường thủ công ở đầu README trong chính terminal đó.

### API trả 500 hoặc UI báo không đọc được JSON

Đọc phản hồi thô và traceback trong terminal uvicorn:

```bash
curl -sS -i 'http://127.0.0.1:8000/alerts?limit=1'
curl -sS -i 'http://127.0.0.1:8000/cases?limit=1'
curl -sS -i http://127.0.0.1:8000/data-quality
kubectl -n cg-serving get pods,svc
```

Kiểm tra Mongo theo cấu hình đang dùng:

```bash
bash ml/run.sh -c 'from pymongo import MongoClient; from cryptoguard_common.config import load_config; c=MongoClient(load_config()["mongo"]["uri"], serverSelectionTimeoutMS=3000); print(c.admin.command("ping")); c.close()'
```

Nếu Mongo chưa lên, kiểm tra Docker Desktop/`docker info`, rồi chạy lại `make up-serving`.
Sau khi API/Mongo phục hồi, nhấn **Cmd + Shift + R** để tải lại UI trên Mac.

### Cổng sink metrics không kết nối được

Giữ terminal sink chạy; đọc lỗi nếu tiến trình kết thúc. Live ở 8001, replay host ở 8002 theo các
lệnh MLS-04. Việc chạy API ở 8000 không tự tạo sink metrics.

### O7 trống

Nạp Gold bằng MLS-07. Dataset hiện có chứa `data_quality_daily.parquet`; endpoint rỗng không tự
sinh báo cáo. Nếu loader lỗi, xử lý traceback trước khi tải lại trang.

### Case study chưa hiện trên Grafana Models

Report/model IF lưu local hoặc MLflow experiment, không tự vào catalog XGBoost/retraining mà
Grafana đang đọc. Dùng `report.md` cho kết quả IF hiện tại; không promote IF vào registry XGBoost.

Protocol và phạm vi task: [ml/README.md](README.md). API: [serving/API.md](../serving/API.md).
