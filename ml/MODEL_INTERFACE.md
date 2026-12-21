# MLS-09 — giao diện model bàn giao R3 / DET-11

Model registry: `cg-pump-model/<version>`, XGBoost **Booster**, objective binary probability.
R5 không sửa detector của R3. Mã sử dụng ở `cg_ml.scoring`, chỉ tải thư viện ML khi cần score/load.

## Input

Một record `symbol_features_1m.v1`. R3 dùng cùng snapshot đã ra quyết định rule, không tính lại feature.
`feature_vector(record)` xuất đúng thứ tự float32 (NaN là missing):

| Thứ tự | Feature | Công thức |
|---:|---|---|
| 1 | price_change_pct | Giá trị có sẵn |
| 2 | volume_z | Giá trị baseline có sẵn |
| 3 | taker_buy_ratio | Giá trị có sẵn |
| 4 | log_trade_count | log1p(trade_count) |
| 5 | log_volume_ratio | log1p(volume_usd / baseline_volume_usd), baseline phải >0 |
| 6 | range_pct | (high − low) / open ×100, open phải >0 |
| 7 | close_vs_vwap_pct | (close − vwap) / vwap ×100, vwap phải >0 |

Danh sách tên/thứ tự là `scoring.FEATURE_COLUMNS`; `PumpScorer` từ chối booster có feature_names khác.
`training.dataset.build_features` và vector online được test parity, bao gồm null/missing.

## Output và cách R3 hiện tại nạp model

R3 mới đã nối `detector.model_scoring.load_scorer()` vào DET-11. Worker nạp một version nguyên
từ `CG_DETECTOR__MODEL_VERSION`, với `CG_DETECTOR__V2__MODEL=true` và pipeline V2.
`model_exchange` mặc định Binance. Bỏ `ALL`, phút thiếu/không đầy đủ và input không hợp lệ.
Version demo `cg-pump-model-demo/N` chỉ được chấm trong replay. Threshold lấy từ run đã train;
đổi pin cần khởi động lại worker, không tự đổi model khi registry xuất hiện version mới.

R5 vẫn cung cấp `ReloadingScorer` cho adapter có nhu cầu reload; đoạn sau minh họa interface,
không mô tả vòng đời worker R3 hiện tại:

```python
from cg_ml.scoring import MlflowSource, ReloadingScorer
from cryptoguard_common.config import load_config

cfg = load_config()
loader = ReloadingScorer(MlflowSource(cfg["mlflow"]["tracking_uri"]))
scorer = loader.current()  # None nếu chưa có model hợp lệ
if scorer is not None:
    score = scorer.score(feature_record)
    if score.is_high:
        reason = score.as_reason()  # MODEL_SCORE_HIGH, value, threshold
        model_version = score.model_version  # cg-pump-model/<version>
```

R3 quyết định cách ghép model với rule và điều kiện feature đầy đủ trước khi score.
Không có model/registry lỗi: tiếp tục rule, giữ `model_version=null`. Reload lỗi giữ model cũ.
`threshold` là `xgb_threshold` đã chọn trên validation và log cùng run MLflow; không chọn bằng test set.
`ModelScore.probability` thuộc [0,1]; `as_reason()` tương thích `alert.v1`. Thiếu threshold không bắn model alert.

## Training và parity

```bash
export PYTHONPATH=libs/common/src:ml/src:serving/src:streaming/detector/src
.venv/bin/python -m cg_ml.training.train \
  --features <gold_features.parquet> --events <pump_cases.parquet> --run-id <provenance-id>
.venv/bin/pytest -q ml/tests/test_scoring.py ml/tests/test_training.py
```

Train/validation/test theo thời gian và sự kiện, có purge vùng biên; mỗi split cần đủ hai lớp.
IsolationForest học train không dùng nhãn; XGBoost dùng class weight. Có TreeSHAP importance,
so sánh model và rule trên cùng test set, log MLflow và đăng ký Booster.
Dữ liệu đính kèm có một ngày sự kiện: đã hỗ trợ fit demo và đăng ký riêng `cg-pump-model-demo`.
Model này chưa có kiểm định XGBoost trên sự kiện độc lập; scorer mặc định không tự tải demo.
Để thử chủ động: `MlflowSource(uri, name="cg-pump-model-demo")`.
Test registry/parity dùng dữ liệu synthetic, chỉ chứng minh code và interface.
R3 đã có image tùy chọn `detector-r5` nhận `ml/src` qua BuildKit context và dependency model.
Xem [Optional R5 scoring](../streaming/detector/README.md#optional-r5-scoring).
Vẫn cần chạy replay trên cluster với cùng pin, kiểm tra `MODEL_SCORE_HIGH` và `model_version`
trên alert thật; test parity synthetic không thay nghiệm thu luồng đó.
