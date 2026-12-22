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

## Output và reload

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
Cần R3 xác nhận call site DET-11, đóng gói dependency `ml/src`, numpy và xgboost trong image detector
và chạy replay cùng version model; đây là phần bàn giao ngoài quyền sửa R5.
