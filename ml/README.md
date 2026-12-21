# ml/: đánh giá và huấn luyện (owner: R5)

Bản bàn giao cập nhật: [Báo cáo HTML R5](reports/R5_REPORT.html) ·
[Toàn bộ lệnh chạy R5](R5_COMMANDS.md).

Đồng bộ R3 ngày 21/12/2026: [trạng thái MLS-06–10](reports/MLS-06-10-R3-sync.vi.md)
và [lệnh replay cập nhật](README_COMMANDS.md#mls-06). HTML R5 đã hợp nhất MLS-01–10,
gồm phần đã làm, bằng chứng local và tiêu chí còn thiếu của từng task.

Phần có thể chuyển review ngay: [bàn giao MLS-01–05](reports/HANDOFF-MLS-01-05.vi.md)
và [MLS-07–10](reports/HANDOFF-MLS-07-10.vi.md), gồm code/tài liệu, bằng chứng local
và điều kiện nghiệm thu còn thiếu.

Metadata/registry SQLite local ở `ml/.artifacts/mlflow.db`. Artifact thực tế theo
`artifact_uri` của run và `source` của model trong MLflow; các run vừa tạo hiện dùng `mlruns/1/`
ở gốc workspace. Một số hướng dẫn/snapshot cũ dùng `ml/mlruns/`; cần kiểm tra metadata trước
khi chuyển máy. Không di chuyển hoặc xóa artifact riêng lẻ khi registry còn trỏ tới chúng;
không đưa DB hoặc model binary vào Git.

```
ml/
├── src/cg_ml/evaluation/metrics.py    # định nghĩa metric = protocol (MLS-06)            ✅
├── src/cg_ml/evaluation/events.py     # đọc & kiểm tra danh sách vụ pump, chọn ngày đối chứng (MLS-01) ✅
├── src/cg_ml/evaluation/report.py     # tổng hợp theo version, Wilson CI, render báo cáo O6  ✅ (MLS-06)
├── src/cg_ml/evaluation/run.py        # CLI: đọc alert replay, ghi reports/<run>.md|json, MLflow ✅ (MLS-06)
├── src/cg_ml/training/                # MLS-08 (P4)
├── evaluation/pump_events_candidates.csv   # 318 ứng viên từ export R4, chờ duyệt
├── notebooks/                         # khám phá; nbstripout trước khi commit
└── tests/
```

## 0. Trạng thái và chạy với dữ liệu đính kèm

Code R5 cho MLS-01–10 nằm trong `ml/` và `serving/`. Trạng thái nghiệm thu từng task,
phụ thuộc và bằng chứng nằm trong [báo cáo R5](reports/R5_REPORT.vi.md).
`pump_events_candidates.csv` đã nhập 318 dòng từ `data/gold/pump_cases.parquet`;
`has_trade_data` là thông tin do R4 cung cấp, không chứng minh mọi vụ đã có feature trong export này.
Protocol vẫn **chờ R3/R4 duyệt**.

```bash
export PYTHONPATH=libs/common/src:ml/src:serving/src:streaming/detector/src
# Không tải thêm dữ liệu, không gọi Kafka/Flink:
.venv/bin/python -m cg_ml.evaluation.attached --data-dir data
# Đo readiness; exit 1 là verdict thiếu dữ liệu, không phải crash:
.venv/bin/python -m cg_ml.training.check_data \
  --features data/gold/symbol_features_1m.parquet --events data/gold/pump_cases.parquet
# Smoke sink → API trên Gold thật với Mongo giả:
.venv/bin/python -m cg_ml.evaluation.smoke
# Dashboard offline:
bash serving/run-local.sh --data-dir data
```

Báo cáo: [O6 Markdown](reports/attached-data/O6.md),
[O6 JSON](reports/attached-data/O6.json),
[smoke/latency](reports/attached-data/local-verification.json).
Scope là **offline_gold_diagnostic**; không gọi đó là end-to-end Kafka replay.
Trên export này có 1 vụ có feature. Training mặc định tự chuyển sang `single_day_demo`;
đánh giá train/val/test độc lập theo sự kiện vẫn cần >=3 ngày có sự kiện.

Thêm `--mongo` để nạp replay features/cases/alerts vào Mongo đã cấu hình; live vẫn tách riêng.
Thêm `--mlflow` để log vào MLflow qua cấu hình chung. Có thể dùng SQLite local để lưu bằng chứng
khi MLflow của R1 chưa chạy:

```bash
CG_MLFLOW__TRACKING_URI=sqlite:///ml/.artifacts/mlflow.db \
  .venv/bin/python -m cg_ml.evaluation.attached --data-dir data --mlflow
.venv/bin/mlflow ui --backend-store-uri sqlite:///ml/.artifacts/mlflow.db --default-artifact-root "$PWD/ml/mlruns" --port 5050
```

Đã train trên export một ngày trong chế độ demo và đăng ký `cg-pump-model-demo` ở MLflow local.
XGBoost được đo lại trên sự kiện đã dùng để fit, nên metric là **in-sample**, `conclusive=false`.
Test MLS-08/09 dùng dữ liệu **synthetic** để kiểm chứng training, registry và parity;
không được dùng metric test đó trong O6.
Giao diện bàn giao R3: [MODEL_INTERFACE.md](MODEL_INTERFACE.md).

| Task | Đã có | Còn cần nghiệm thu |
|---|---|---|
| MLS-01 | Protocol, `events.py`, CSV 318 ứng viên | R3/R4 duyệt cohort và ngày đối chứng |
| MLS-06 | CLI strict USD và thử nghiệm BTC có đối soát, MD/JSON, receipt MLflow | Chạy trên bằng chứng replay thật cùng run; MLflow `logged`; chưa kết luận O6 USD |

Protocol này là **luật đánh giá**. Mọi thay đổi sau khi đã có kết quả O6 phải ghi vào §8 (changelog).

## 1. Protocol đánh giá

### 1.1 Ground truth: tập vụ pump

Nguồn: dataset pump-and-dump của SystemsLab-Sapienza (GitHub `SystemsLab-Sapienza/pump-and-dump-dataset`),
gồm các sự kiện pump đã được xác nhận từ các nhóm Telegram ([Morgia et al., arXiv:2105.00733](https://arxiv.org/abs/2105.00733)).
Mỗi sự kiện có symbol, sàn, thời điểm thông báo pump. Số lượng và định dạng file **phải được BAT-01 xác minh trực tiếp** trên repo trước khi dùng; protocol không giả định con số cụ thể.

Một vụ được đưa vào tập đánh giá khi **đủ cả 4 tiêu chí**:

| # | Tiêu chí | Lý do (đối chiếu code) |
|---|---|---|
| 1 | `has_trade_data = true`: có dữ liệu giao dịch Binance spot trên data.binance.vision quanh thời điểm thông báo | Không có dữ liệu thì không replay được |
| 2 | **Quote là USD stablecoin** (`USDT`, `USDC`, `FDUSD`, `USD`) | `canonical_trade` chỉ điền `quote_qty_usd` cho quote thuộc `USD_QUOTES`. Quote khác (ví dụ BTC) làm `volume_usd` = null → `volume_z` = null → pump-v1 không bao giờ bắn. Vụ như vậy **không thể phát hiện theo thiết kế**, nên không được tính vào recall |
| 3 | Thời điểm nằm trong dữ liệu đã tải (local ≤ `data_budget.max_days_history` = 7 ngày) | Giới hạn tài nguyên local (C3) |
| 4 | Không có vụ khác cùng symbol trong vòng 60 phút trước đó | Hai vụ chồng lấn sẽ làm một alert khớp hai vụ, méo recall |

`events.py` lọc metadata/quote/ID/chồng lấn và trả về **danh sách lý do loại**.
Caller phải xác nhận coverage thời gian của export/replay; `evaluation.attached` kiểm tra thêm feature quanh sự kiện. Báo cáo O6 phải ghi số vụ đầu vào, số vụ bị loại theo từng lý do, và số vụ dùng.

> **Rủi ro lớn ở P0 (cần quyết định cùng R3, R4):** mô tả của dataset trên Papers With Code ghi rằng các vụ giao dịch cặp `SYM/BTC`. Nếu đúng, tiêu chí 2 có thể loại phần lớn tập. Có hai hướng: (a) chỉ dùng các vụ USDT (có thể ít), hoặc (b) R2/R3 thêm quy đổi BTC→USD cho `quote_qty_usd` (thay đổi contract hành vi, cần ADR). Protocol này chọn (a) làm mặc định vì không đổi contract. Team cần chốt trước khi chạy O6.

Mục tiêu: **≥ 5 vụ dùng được** (BAT-06). Nếu không đạt, báo sớm và ghi rõ trong báo cáo rằng kết quả không đủ tin cậy.

**Định dạng `evaluation/pump_events_candidates.csv`** (một dòng một vụ):

| Cột | Ví dụ kiểu | Ý nghĩa |
|---|---|---|
| `event_id` | chuỗi duy nhất | Khóa của vụ, xuất hiện trong báo cáo |
| `symbol` | `ABC-USDT` | Canonical `BASE-QUOTE` |
| `exchange` | `binance` | Sàn (MVP chỉ Binance cho ground truth) |
| `quote` | `USDT` | Quote asset, dùng để kiểm tiêu chí 2 |
| `start_ts_us` | số nguyên µs UTC | Thời điểm thông báo pump (event time) |
| `has_trade_data` | `true` / `false` | Đã kiểm tra thật trên binance.vision (tiêu chí 1) |
| `source` | ghi chú nguồn | Đường dẫn/tên file trong dataset |
| `notes` | tự do | Ghi lý do nếu nghi ngờ |

File này chỉ được chuyển sang `contracts/reference/` khi R4 duyệt (CODEOWNERS: `/contracts/reference/` thuộc R4).

### 1.2 Ngày bình thường đối chứng

Với mỗi vụ dùng được, chọn **1 ngày đối chứng** của cùng symbol, cách ít nhất 2 ngày so với mọi ngày có vụ của symbol đó. Hàm `pick_control_days` chọn **xác định** (không ngẫu nhiên) nên có thể tái lập.

Replay gồm: các ngày có vụ + các ngày đối chứng. Gọi `days_covered` là **số cặp (symbol, ngày) đã replay**. Đây là mẫu số của `false_alerts_per_day`.

### 1.3 Cửa sổ match (tham số, luôn ghi trong báo cáo)

Mặc định: **từ 10 phút trước đến 30 phút sau** thời điểm thông báo, tính trên `alert.window_start_ts_us`. Logic nằm trong `metrics.py` (`before_minutes`, `after_minutes`). Chỉ alert loại `PUMP_SUSPECTED` được tính là phát hiện (`DUMP_PHASE` không tính).

Một alert khớp một vụ khi: cùng symbol, cùng sàn (hoặc alert sàn `ALL`), và thời điểm window nằm trong cửa sổ.
Đây là định nghĩa strict USD hiện hành. Riêng thử nghiệm BTC của ADR-0010 chấm trên pump Binance;
bản tổng hợp `ALL` được đối soát nhưng loại khỏi metric để không tính lại cùng tín hiệu.

### 1.4 Metric (định nghĩa trong `metrics.py`)

| Metric | Công thức | Ghi chú |
|---|---|---|
| **Recall** | số vụ có ≥ 1 alert khớp / số vụ | Kèm khoảng tin cậy 95% Wilson |
| **Precision** | số alert pump khớp một vụ / tổng alert pump | |
| **Precision@10** | trong 10 alert pump có `risk_score` cao nhất, tỉ lệ khớp một vụ | Đo chất lượng xếp hạng |
| **Độ trễ trung vị** | trung vị của (`window_end` của alert đầu tiên khớp − thời điểm thông báo), đơn vị giây | Event time, không wall clock |
| **Alert sai / ngày** | số alert pump không khớp / `days_covered` | |

Báo cáo luôn có **số vụ (n)**. Khi n < 5 báo cáo ghi "không đủ để kết luận".

### 1.5 Quy tắc trung thực (bắt buộc)

1. **Không chọn kết quả đẹp.** Mọi lần chỉnh rule phải chạy lại trên cùng tập và ghi thành version mới (`pump-v2`), không ghi đè version cũ.
2. **Event time.** Đánh giá không đọc đồng hồ tường. Tốc độ replay (`replay.speed`) không được ảnh hưởng kết quả.
3. **Replay không lẫn live.** Mọi alert đưa vào đánh giá phải có `replay_run_id` khác null. `run.py` từ chối alert live và từ chối trộn nhiều run. Alert từ `alerts_replay` (Mongo) hoặc `replay.alerts.v1` mới được dùng.
4. **Luôn ghi kèm:** `replay_run_id`, `rule_version` (và `model_version` nếu có), tham số cửa sổ, danh sách vụ dùng và bị loại, ngày đối chứng.
5. **Tham số rule** được ghi trong `config/base.yaml` tại commit đánh giá; báo cáo lưu `rule_version`, và commit hash của repo khi chạy.
6. **Split train/test theo sự kiện hoặc thời gian** cho model (P4, MLS-08). Không random theo dòng.

## 2. Luồng chạy đánh giá (MLS-06)

Mặc định vẫn lọc strict USD. [Thử nghiệm BTC](R5_COMMANDS.md#replay-btc)
đòi hỏi manifest R2 và feature đã đối chiếu đúng run, xuất báo cáo riêng
trong khi chờ duyệt [ADR-0010](../docs/decisions/ADR-0010-btc-replay.md).

```
R2 ING-07: replay.canonical.trades.v1  (các ngày có vụ + ngày đối chứng, một replay_run_id)
     → R3 DET-07: detector chế độ replay → replay.alerts.v1
     → serving sink (replay mode, MLS-04) → Mongo alerts_replay
     → cg_ml.evaluation.run: đọc alerts_replay theo run id → evaluate() + precision_at_k()
     → reports/<run_id>.md + <run_id>.json, log MLflow (experiment cryptoguard-pump)
```

Chạy offline (khi chưa có Mongo), từ file JSONL đã export:

```bash
PYTHONPATH=ml/src python -m cg_ml.evaluation.run \
  --events ml/evaluation/pump_events_candidates.csv \
  --alerts-file data/tmp/replay_alerts.jsonl \
  --days-covered 14 \
  --out-dir data/notebook-outputs/reports
```

Chạy với Mongo (sau khi sink replay đã ghi):

```bash
PYTHONPATH=ml/src python -m cg_ml.evaluation.run \
  --events ml/evaluation/pump_events_candidates.csv \
  --mongo --run-id <replay_run_id> --days-covered 14
```

`--days-covered` là số cặp (symbol, ngày) đã replay, xem §1.2.
Riêng strict USD có thể suy số ngày quan sát từ `--features-file` JSONL/Parquet và `--run-id`;
chỉ đếm feature đầy đủ có baseline, ghi cảnh báo không chứng minh 24 giờ.
Không dùng cách suy này thay manifest BTC. [Các lệnh hiện hành](README_COMMANDS.md#mls-06)
nêu rõ hai chế độ và các đầu vào cần có.

Mỗi lượt tạo thêm `<run_id>.tracking.json`: `logged` kèm ID MLflow đã hoàn tất,
`failed`/`unavailable` khi chưa ghi được, `skipped` khi dùng `--no-mlflow`.
Report local giữ lại ở cả bốn trạng thái; chỉ `logged` đáp ứng phần lưu MLflow của MLS-06.
Report kèm hash input file và provenance Git; bản ZIP không có `.git` ghi `unknown`.

## 3. Huấn luyện model (P4, MLS-08)

Dashboard cuối đọc model đã lưu và điểm replay qua `/model/summary`, `/model/scores`.
Chạy `bash serving/run-local.sh` rồi mở `#/model` với mode/run replay để xem trực tiếp;
hoặc dùng `python -m cg_serving.model_replay --run-id <id>` để xuất điểm vào Mongo của kind.
Chi tiết cấu hình, biểu đồ và giới hạn đánh giá: [serving/README.md](../serving/README.md).

Dữ liệu: `cg.gold.symbol_features_1m` ghép `gold.pump_cases`. Nhãn = 1 cho window nằm trong `[announce − 2 phút, announce + 10 phút]`, còn lại = 0. Chia train/test **theo sự kiện**. Mô hình: IsolationForest (baseline không giám sát) và XGBoost (có nhãn, class weight). Log và đăng ký `cg-pump-model` trên MLflow. Điểm số phải khớp giữa offline và online (MLS-09).

## 4. Cấu trúc và quy ước

- `metrics.py` là **định nghĩa** metric. Đổi định nghĩa = đổi protocol, cần duyệt như §8.
- Notebook: strip output trước khi commit (`nbstripout`). Dữ liệu không nằm trong git (`data/`).
- Không có model binary trong git. Model đi qua MLflow.

## 5. Kiểm thử

```bash
make test       # toàn repo; ml/tests gồm test_metrics.py, test_events.py, ...
```

## 6. Câu hỏi mở (chuyển cho giảng viên và team)

- Demo bằng replay có được tính là streaming không? (luồng live vẫn chạy song song, xem team/05 §12).
- Có chấp nhận quy đổi BTC→USD (đổi contract hành vi) để tăng số vụ dùng được không?

## 7. Duyệt protocol

- [ ] R3 duyệt (tiêu chí phát hiện, cửa sổ, quy đổi quote)
- [ ] R4 duyệt (tiêu chí dữ liệu, ngày đối chứng, di chuyển CSV sang `contracts/reference/`)
- [ ] BAT-01 điền `pump_events_candidates.csv`, báo số vụ dùng được (n) và số vụ bị loại theo lý do

## 8. Changelog protocol

| Ngày | Version | Thay đổi | Lý do | Duyệt bởi |
|---|---|---|---|---|
| (MLS-01) | 1.0 | Protocol ban đầu | Chốt luật trước khi có kết quả | chờ R3, R4 |
| 21/12/2026 | BTC experiment | Giữ strict USD; BTC xác minh manifest, chỉ chấm Binance, bỏ ALL và dump | Khớp phạm vi bằng chứng R3 và tránh tính trùng bản tổng hợp | ADR-0010 chờ R2–R5 duyệt |

## 7b. Chạy huấn luyện (MLS-08)

```bash
pip install -r ml/requirements.txt
PYTHONPATH=batch/src:ml/src python -m cg_ml.training.export_gold --from <ngày đầu> --to <ngày cuối>
PYTHONPATH=ml/src:streaming/detector/src python -m cg_ml.training.train \
  --features data/tmp/gold_features.parquet --events data/tmp/pump_cases.csv
```

- `--split-mode auto` (mặc định): một ngày pump chạy demo; >=3 ngày dùng train/val/test theo thời gian.
- `--split-mode event_time`: bắt buộc >=3 ngày pump; dưới 5 vụ test ghi `conclusive=false`.
- `--split-mode single_day_demo`: chỉ hỗ trợ một ngày pump; luôn `conclusive=false`, XGBoost in-sample.
- Với `event_time`, ngưỡng XGBoost chọn trên val. Demo một ngày dùng ngưỡng cố định.
- Ngưỡng IsolationForest là quantile 99,9% của điểm trên train.
- Model đăng ký `cg-pump-model` là XGBoost booster: `predict()` trả xác suất. Input theo `dataset.FEATURE_COLUMNS`.

## 9. Ghi chú triển khai local 2026-12-15

- `evaluation.attached` là một chẩn đoán Gold riêng; không đổi protocol strict USD của replay.
  Cặp BTC chỉ được dùng ở chẩn đoán này khi Gold có USD volume. Candidate `pump-v2-candidate`
  ở `ml/config/evaluation.yaml` chưa được R3 duyệt và không thay đổi `config/base.yaml`.
- `build_report(..., expected_versions=[...], run_id=...)` ghi cả version không có alert;
  CLI `evaluation.run --version pump-v1 --run-id ...` giữ provenance cho run rỗng.
- Training nhận CSV/Parquet pump_cases. Split thời gian purge vùng của sự kiện thuộc split khác
  để sự kiện sát nửa đêm không rò nhãn; mode `event_time` bắt buộc cả hai lớp trong từng split.
- File `serving.load_parquet` đã đặt đúng package; API giữ shape contract sau khi loại storage fields.
- Không thay đổi contract hoặc code thuộc R1–R4. Mọi phê duyệt protocol/triển khai chung vẫn ghi trong PR.

## 10. MLS-08: huấn luyện khi chỉ có một ngày pump

```bash
export PYTHONPATH=libs/common/src:ml/src:serving/src:streaming/detector/src
.venv/bin/python -m cg_ml.training.check_data \
  --features data/gold/symbol_features_1m.parquet --events data/gold/pump_cases.parquet
CG_MLFLOW__TRACKING_URI=sqlite:///ml/.artifacts/mlflow.db \
.venv/bin/python -m cg_ml.training.train \
  --features data/gold/symbol_features_1m.parquet --events data/gold/pump_cases.parquet \
  --run-id mls08-single-day --out ml/.artifacts/training-single-day.json
```

Không cần thêm flag: `auto` nhận diện một ngày pump. Có thể thêm `--no-mlflow` để chỉ train và ghi
báo cáo, nhưng khi đó model không được lưu vào registry. Mode đánh giá độc lập vẫn gọi bằng
`--split-mode event_time`.

- Chỉ lấy symbol có sự kiện; không lấy BTC/ETH năm 2026 làm dữ liệu bình thường cho GTO năm 2020.
- IsolationForest chỉ học cửa sổ bình thường có volume_z trước sự kiện trong cùng ngày UTC,
  cách thời điểm thông báo ít nhất 10 phút; không học khoảng chẩn đoán.
- XGBoost học các cửa sổ bình thường đó và **toàn bộ khoảng sự kiện**, giữ đủ nhãn pump/normal.
  Không chia ngẫu nhiên các dòng của cùng một vụ. Không có test sự kiện độc lập cho XGBoost.
- XGBoost dùng ngưỡng cố định 0,5; IF dùng quantile 99,9% điểm trên normal train.
  Không chọn ngưỡng bằng kết quả của vụ pump đang chẩn đoán.
- Cấu hình ở `ml/config/training.yaml`, ghi đè qua `CG_TRAINING__*` của `load_config()`.
- Demo đăng ký riêng `cg-pump-model-demo`; scorer R3 mặc định vẫn dùng `cg-pump-model`.
- Báo cáo có `evaluation_mode=single_day_demo`, `independent_test_events=0`, scope riêng từng model,
  `conclusive=false`, TreeSHAP và cảnh báo việc XGBoost đã học sự kiện.

Xem [báo cáo một ngày](reports/MLS-08-single-day.md). Đây là ngoại lệ demo theo yêu cầu người dùng;
protocol đánh giá độc lập MLS-01/O6 vẫn giữ nguyên.

Tập final một ngày: `single_day_demo` bỏ mọi ngày khác ngay cả khi file đầu vào chứa lịch sử.
Đã kiểm tra file chỉ có ngày 03/11/2020: 105 normal train, 227 supervised fit, 122 diagnostic windows.
