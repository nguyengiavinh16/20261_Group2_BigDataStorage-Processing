# IsolationForest và XGBoost · MLS-08/MLS-09

Thiết lập biến `FEATURES`, `EVENTS` và môi trường theo mục C của [sổ lệnh R5](R5_COMMANDS.md).
Gold có metadata `source`; các lệnh dưới chọn lịch sử `binance_vision`. Live chưa gắn nhãn dùng nhánh anomaly diagnostic ở MLS-08A.

| Chế độ | Khi dùng | Registry |
|---|---|---|
| `single_day_demo` | Một ngày sự kiện có features; XGBoost đo trên tập fit, `conclusive=false`. | `cg-pump-model-demo` |
| `event_time` | Ít nhất ba ngày sự kiện, đủ nhãn/đối chứng cho train/validation/test. | `cg-pump-model` |
| Comparison của Spark retrain | Đúng split/evaluator của GBT/KMeans. | Baseline metrics cùng run `cg-pump-mllib`, không đăng ký model sklearn. |

## Demo một ngày

```bash
.venv/bin/python -m cg_ml.training.check_data --features "$FEATURES" --events "$EVENTS" --source binance_vision --split-mode single_day_demo &&
.venv/bin/python -m cg_ml.training.train --features "$FEATURES" --events "$EVENTS" --source binance_vision --split-mode single_day_demo --run-id mls08-demo-local --out ml/.artifacts/training-single-day.json
```

IsolationForest học phút bình thường trước sự kiện trong cùng ngày và cùng symbol, có khoảng cách bảo vệ. XGBoost fit cả vùng chẩn đoán có nhãn; metric của nó trong chế độ này là in-sample. Không lấy các ngày/symbol khác làm đối chứng cho demo.
Thêm `--no-mlflow` nếu chỉ cần report; dashboard khi đó không nhận model mới.

## Đánh giá độc lập

```bash
.venv/bin/python -m cg_ml.training.check_data --features "$FEATURES" --events "$EVENTS" --source binance_vision --split-mode event_time &&
.venv/bin/python -m cg_ml.training.train --features "$FEATURES" --events "$EVENTS" --source binance_vision --split-mode event_time --run-id mls08-event-time --out ml/.artifacts/training-event-time.json
```

Ngưỡng XGBoost chọn trên validation; ngưỡng IsolationForest dùng quantile train. Purge vùng sự kiện sát biên, không chia random theo dòng. Ít hơn năm sự kiện test vẫn ghi kết quả chưa đủ kết luận.
Snapshot hiện chỉ có một ngày sự kiện có coverage nên readiness `event_time` sẽ từ chối.

## Dashboard và bàn giao

Dashboard dùng `cg-pump-model-demo` theo `serving/config/local.yaml`. Khởi động lại sau khi đăng ký version mới:

```bash
bash serving/scripts/run-local.sh --data-dir data --port 8010
```

Input/output cho R3 và CLI ghi điểm replay vào Mongo: [MODEL_INTERFACE.md](MODEL_INTERFACE.md), [Serving](../../serving/README.md).
Input là `dataset.FEATURE_COLUMNS`. Registry chuẩn lưu XGBoost Booster, điểm là xác suất.
Metric sklearn path có thể dùng average precision; không trộn trực tiếp với PR-AUC Spark khi so sánh.

So sánh bốn model trên cùng holdout bằng `--compare-sklearn`: [Spark retrain](MLLIB_RETRAIN.md).
Kết quả thực nghiệm hiện tại: [RETRAIN-2026-12-22.md](../reports/RETRAIN-2026-12-22.md).
