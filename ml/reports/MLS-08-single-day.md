# MLS-08 — hỗ trợ một ngày pump

Cập nhật theo yêu cầu người dùng: cho phép train khi chỉ có feature quanh một ngày pump.
Thay đổi nằm trong `ml/`; không đổi contract hoặc code các vai trò khác.

## Hành vi

`training.train` và `training.check_data` mặc định `--split-mode auto`.
Có đúng một ngày pump dùng được thì chuyển sang `single_day_demo`; không còn báo lỗi cần >=3 ngày.
`--split-mode event_time` vẫn giữ kiểm định train/validation/test theo thời gian và yêu cầu >=3 ngày.
Hai ngày sự kiện chưa được tự chuyển sang demo một ngày.

- **IsolationForest:** fit các cửa sổ bình thường cùng symbol, cùng ngày UTC, trước sự kiện và có volume_z;
  ngưỡng từ quantile điểm trên normal train. Khoảng chẩn đoán chưa được dùng để fit IF.
- **XGBoost:** fit normal history cùng toàn bộ khoảng chứa sự kiện, dùng class weight.
  Sự kiện không bị xé ngẫu nhiên thành các dòng train/test. Không có tập sự kiện độc lập để test XGBoost;
  metric ghi `in_sample_diagnostic`, ngưỡng cố định 0,5 lấy từ cấu hình.
- Cả hai dùng cùng 122 cửa sổ chẩn đoán để so với rule; scope đánh giá của từng model được ghi riêng.
- Toàn bộ demo luôn `conclusive=false`, `independent_test_events=0` ở cấp báo cáo XGBoost.
  Không dùng metric này để kết luận độ chính xác trên sự kiện chưa thấy.

## Đã chạy trên dữ liệu đính kèm

Sự kiện GTO-BTC ngày 03/11/2020, 16:00 UTC:

| Nhóm dữ liệu | Cửa sổ | Cửa sổ nhãn pump |
|---|---:|---:|
| normal_train cho IF | 105 | 0 |
| supervised_fit cho XGBoost | 227 | 12 |
| diagnostic | 122 | 12 |

BTC/ETH năm 2026 không được dùng làm normal history của GTO năm 2020.
Báo cáo đầy đủ: [training-single-day.json](attached-data/training-single-day.json).

| Model | Recall trên 1 vụ | Precision alert | Precision@10 | Scope |
|---|---:|---:|---:|---|
| XGBoost | 1/1 | 92,86% | 100% | Đo lại trên sự kiện đã học |
| IsolationForest | 1/1 | 100% | 100% | Normal trước sự kiện → khoảng sự kiện chưa học |
| pump-v1 | 0/1 | 0% | 0% | Rule trên cùng khoảng |

Chỉ là một vụ; các ngày có quan sát không bảo đảm dữ liệu đủ 24 giờ, nên không suy rộng false-alert/day.
Nhãn pump là cửa sổ thời gian do protocol quy định, không phải xác nhận hành vi ở từng trade.

## Lưu model

Đã train và log vào MLflow SQLite local `ml/.artifacts/mlflow.db`.
Demo đăng ký riêng **cg-pump-model-demo**, giữ scorer R3 mặc định đọc `cg-pump-model`.
Bằng chứng: [registry và parity](attached-data/single-day-model-verification.json).

```bash
export PYTHONPATH=libs/common/src:ml/src:serving/src:streaming/detector/src
CG_MLFLOW__TRACKING_URI=sqlite:///ml/.artifacts/mlflow.db \
.venv/bin/python -m cg_ml.training.train \
  --features data/gold/symbol_features_1m.parquet \
  --events data/gold/pump_cases.parquet \
  --run-id mls08-single-day \
  --out ml/.artifacts/training-single-day.json
```

Thêm `--no-mlflow` để chỉ ghi báo cáo; khi đó không lưu model vào registry.
Config ở `ml/config/training.yaml`, override bằng `CG_TRAINING__*` qua `load_config()`.

## Kiểm thử

Test mới kiểm tra: auto readiness một ngày, giữ chế độ strict, không đưa future/khác symbol vào normal train,
không xé nhãn sự kiện, train cả hai model, scope in-sample, registry demo tách riêng và parity online/offline.
Không thay điều kiện nghiệm thu đánh giá độc lập của MLS-01/O6. R3 cần chọn rõ registry demo nếu muốn chạy thử.

Kết quả kiểm thử sau thay đổi: `make test` **393 passed, 1 skipped, 21 deselected**.
`ruff check ml serving` và `ruff format --check ml serving` qua.
`make lint test` vẫn dừng ở 39 file format ngoài phạm vi R5; test được chạy riêng và qua.
Đã đối chiếu 122 cửa sổ GTO: chênh lệch lớn nhất giữa score offline/online bằng **0,0**.
Model local `cg-pump-model-demo/4`, run FINISHED; registry `cg-pump-model` không bị thay đổi.

Tập final giới hạn đúng một ngày UTC. Đã kiểm tra bằng file Parquet chỉ chứa 03/11/2020;
không dùng các ngày lịch sử để fit normal train. Baseline/volume_z giữ nguyên giá trị có sẵn từ R4.
