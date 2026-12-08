# ml/: đánh giá và huấn luyện (owner: R5)

```
ml/
├── src/cg_ml/evaluation/metrics.py    # định nghĩa metric = protocol (MLS-06)            ✅
├── src/cg_ml/evaluation/events.py     # đọc & kiểm tra danh sách vụ pump, chọn ngày đối chứng (MLS-01) ✅
├── src/cg_ml/evaluation/report.py     # tổng hợp theo version, Wilson CI, render báo cáo O6  ✅ (MLS-06)
├── src/cg_ml/evaluation/run.py        # CLI: đọc alert replay, ghi reports/<run>.md|json, MLflow ✅ (MLS-06)
├── src/cg_ml/training/                # MLS-08 (P4)
├── evaluation/pump_events_candidates.csv   # danh sách vụ pump (template, BAT-01 điền)
├── notebooks/                         # khám phá; nbstripout trước khi commit
└── tests/
```

## 0. Trạng thái

| Task | Nội dung | Trạng thái |
|---|---|---|
| MLS-01 | Protocol này + `events.py` + template CSV | Viết xong. **Chờ R3, R4 duyệt** (PR) và BAT-01 điền danh sách vụ |
| MLS-06 (phần R5) | `report.py`, `run.py`: tổng hợp theo version, Wilson CI, báo cáo MD + JSON, `--mlflow` | Code và test xong (18 test ml). Chạy end-to-end thật khi R2 (ING-07) và R3 (DET-07) xong. MLflow logging bật mặc định; `--no-mlflow` để tắt. Nếu MLflow không chạy, file local vẫn được ghi |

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

`events.py` áp dụng đúng 4 tiêu chí này và trả về **danh sách lý do loại** cho từng vụ. Báo cáo O6 phải ghi số vụ đầu vào, số vụ bị loại theo từng lý do, và số vụ dùng.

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

File này sẽ được chuyển sang `contracts/reference/` khi R4 duyệt (CODEOWNERS: `/contracts/reference/` thuộc R4).

### 1.2 Ngày bình thường đối chứng

Với mỗi vụ dùng được, chọn **1 ngày đối chứng** của cùng symbol, cách ít nhất 2 ngày so với mọi ngày có vụ của symbol đó. Hàm `pick_control_days` chọn **xác định** (không ngẫu nhiên) nên có thể tái lập.

Replay gồm: các ngày có vụ + các ngày đối chứng. Gọi `days_covered` là **số cặp (symbol, ngày) đã replay**. Đây là mẫu số của `false_alerts_per_day`.

### 1.3 Cửa sổ match (tham số, luôn ghi trong báo cáo)

Mặc định: **từ 10 phút trước đến 30 phút sau** thời điểm thông báo, tính trên `alert.window_start_ts_us`. Logic nằm trong `metrics.py` (`before_minutes`, `after_minutes`). Chỉ alert loại `PUMP_SUSPECTED` được tính là phát hiện (`DUMP_PHASE` không tính).

Một alert khớp một vụ khi: cùng symbol, cùng sàn (hoặc alert sàn `ALL`), và thời điểm window nằm trong cửa sổ.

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

## 3. Huấn luyện model (P4, MLS-08)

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

## 7b. Chạy huấn luyện (MLS-08)

```bash
pip install -r ml/requirements.txt
PYTHONPATH=batch/src:ml/src python -m cg_ml.training.export_gold --from <ngày đầu> --to <ngày cuối>
PYTHONPATH=ml/src:streaming/detector/src python -m cg_ml.training.train \
  --features data/tmp/gold_features.parquet --events data/tmp/pump_cases.csv
```

- Cần pump ở **≥ 3 ngày khác nhau** (train/val/test theo thời gian); dưới 5 vụ test thì kết quả ghi `conclusive=false`.
- Ngưỡng XGBoost chọn trên val. Ngưỡng IsolationForest là quantile 99,9% của điểm trên train.
- Model đăng ký `cg-pump-model` là XGBoost booster: `predict()` trả xác suất. Input theo `dataset.FEATURE_COLUMNS`.
