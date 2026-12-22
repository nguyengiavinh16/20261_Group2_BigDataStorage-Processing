# MLS-08 · Huấn luyện lại từ Gold bằng Spark MLlib

Job `cg_ml.jobs.train_mllib` fit lại từ đầu mỗi lần chạy. Pipeline sklearn/XGBoost cũ và registry `cg-pump-model` vẫn độc lập. Job Spark dùng tên `cg-pump-mllib` trong `config/base.yaml`.

Phạm vi: **MLS-08/MLS-09**, triển khai phần R5 trong tài liệu `ml-retraining.md` được cung cấp. Kết quả chạy mới: [retrain ngày 22/12/2026](../reports/RETRAIN-2026-12-22.md).

## Chạy ngay với snapshot local

Chuẩn bị Python 3.11, JDK 17, PySpark 3.5.3 và các requirements ML như [sổ lệnh R5](R5_COMMANDS.md). Từ gốc project:

```bash
bash ml/scripts/retrain-local.sh data/r5
# Hoặc chỉ định ngày UTC thay cho ngày cuối snapshot:
bash ml/scripts/retrain-local.sh data/r5 2026-12-08
```

Hai dòng là hai lựa chọn. Script tạo `ml/.artifacts/retrain-XXXXXXXX/` chứa `result.json`, `tracking.db` và `mlruns/`. Database và artifact path được đặt rõ trong project; mỗi lần chạy dùng registry riêng để không phụ thuộc đường dẫn cũ trong Downloads. Script luôn truyền `--dry-run`; local snapshot không đổi champion.

Script gọi CLI hiện có với cờ mới `--compare-sklearn`. Nếu dùng registry đã chọn trong terminal, có thể gọi trực tiếp:

```bash
PYTHONPATH=libs/common/src:ml/src:batch/src .venv/bin/python -m cg_ml.jobs.train_mllib \
  --data-dir data/r5 --as-of 2026-12-08 --compare-sklearn --dry-run
```

Lệnh trực tiếp cần đặt `MLFLOW_TRACKING_URI` trước để chọn đúng registry. `--no-mlflow` bỏ ghi registry. Cờ comparison cần sklearn/XGBoost trên driver và từ chối thu về driver quá `max_rows` cấu hình; image Spark chuẩn của R1 chưa cài các thư viện comparison tùy chọn này.

## So sánh và tham số R5

- Bảy `FEATURE_COLUMNS` giữ nguyên tên/thứ tự giữa Spark và sklearn. Không thêm `trade_id`, `ingest_ts_us` hay dấu hiệu inject vào feature.
- GBT, KMeans, XGBoost và IsolationForest được đánh giá trên **cùng các phút holdout, domain, nhãn và event đủ coverage**. Rule cũng dùng tập đó. PR-AUC dùng cùng evaluator Spark; không trộn với average precision của báo cáo sklearn cũ.
- XGBoost chỉ fit phút có nhãn trong train, dùng class weight. IsolationForest ưu tiên phút live không khớp sự kiện, nếu không có thì dùng đối chứng có nhãn; ngưỡng lấy từ phân vị train. Cả hai không dùng holdout để chọn ngưỡng hay fit preprocessing.
- Mặc định comparison ở `ml/config/retraining.yaml`; `CG_MLLIB__COMPARISON__*` ghi đè qua `load_config()`. GBT/KMeans, holdout và gate tiếp tục dùng `config/base.yaml`, không có sửa cấu hình chung trong lần bàn giao này.
- `comparison.json` và metric `comparison_*` được log cùng run GBT trong MLflow. Baseline sklearn chỉ phục vụ so sánh, không thay registry/champion Spark.
- Chọn **2 sự kiện thật có phút dương trong holdout** làm ngưỡng tối thiểu của gate hiện tại; thiếu field `real_test_events` cũng chặn. Đây là điều kiện tối thiểu của hệ thống, không đủ để tuyên bố chất lượng O6 ổn định. Báo cáo O6 vẫn cần coverage rộng hơn và tối thiểu năm vụ theo protocol.
- Snapshot hiện tại không có sự kiện thật trong holdout nên chưa đủ căn cứ tune feature/parameter hoặc tắt dry-run. Không chọn tham số bằng cách thử trên test rồi giữ kết quả đẹp. Cần thêm nhãn và validation theo thời gian trước khi tuning; giữ champion hiện có cho tới khi gate đạt.

## Chạy thử

Dùng cluster local đã có Gold, Spark Operator, MLflow và quyền đọc Iceberg/MinIO. Khi cập nhật mã Python, build lại image từ thư mục gốc.

```bash
make image-batch image-mltrain
```

Trong Airflow, chọn `ml_retrain_daily` và Trigger. DAG trong bản dự án này có lịch `30 3 * * *`, lấy ngày logic làm `as_of`, đặt `max_active_runs=1` và mặc định `dry_run=true`. Ví dụ cấu hình một ngày đã kết thúc theo UTC.

```json
{"as_of":"2026-12-20","synthetic":[],"dry_run":true}
```

Ngày ví dụ cần được thay bằng ngày có dữ liệu phù hợp. Có thể thêm đường dẫn `s3a://cg-lake/tmp/ml/synthetic/<run>` do R2 xuất vào mảng `synthetic`. Không cần export Gold. DAG và manifest Kubernetes thuộc phần tích hợp của R1.

Để kiểm tra khi đã có quyền truy cập catalog từ máy chạy Spark, đặt biến môi trường cho profile local rồi chạy một trong hai lệnh sau.

```bash
export PYTHONPATH="$PWD/libs/common/src:$PWD/batch/src:$PWD/ml/src"
.venv/bin/python -m cg_ml.jobs.train_mllib --as-of 2026-12-20 --no-mlflow
.venv/bin/python -m cg_ml.jobs.train_mllib --as-of 2026-12-20 --dry-run
```

`--no-mlflow` chỉ in kết quả JSON. `--dry-run` vẫn ghi run và đăng ký challenger nếu fit được GBT. Bỏ cờ này ở CLI hoặc đặt `dry_run=false` khi trigger DAG sẽ cho phép đổi champion nếu đủ điều kiện. Để bật tự động ở **lịch hằng ngày**, R1 cần thay mặc định DAG và triển khai lại sau khi nhóm đã kiểm chứng. Chỉ để một tiến trình cập nhật alias tại một thời điểm.

## Dữ liệu và nhãn

| Nguồn | Cách sử dụng |
|---|---|
| Gold `source=binance_vision` | Ghép với `gold.pump_cases` có `has_trade_data=true`. Các phút xa sự kiện là mẫu đối chứng giả định. |
| Gold `source=live` | Phút chưa xác nhận nằm ngoài vùng sự kiện làm mẫu bình thường cho KMeans. GBT chỉ dùng phút có nhãn. |
| `replay.inject` | Đọc `features.jsonl` và `labels.csv`. Mỗi thư mục có miền riêng. Chỉ nhận phút trong cửa sổ huấn luyện và holdout. |
| Analyst | Nhận pump có nguồn `manual` hoặc `analyst` từ `pump_cases`, hoặc đọc view tùy chọn qua `CG_MLLIB__ANALYST_TABLE`. |

View analyst là giao diện đề xuất cho P6. Cần các trường `pump_id, symbol, exchange, announce_ts_us, source, has_trade_data` như `pump_cases`. Cột số nguyên tùy chọn `label` nhận 1 cho pump, 0 cho **đúng phút UTC** đã xác minh bình thường. Nếu thiếu cột này, view phải chỉ chứa pump đã xác nhận. Khi chồng lấn, vùng pump và vùng mơ hồ được ưu tiên hơn nhãn âm. Dashboard hiện chưa ghi view này. Cấu hình qua `load_config()` trên driver, không cần thay Kafka contract.

- Chỉ đọc cửa sổ 60 giây hoàn chỉnh trên sàn cấu hình (mặc định Binance). Giữ lần tính mới nhất cho mỗi miền, symbol, sàn và phút. Gold phải có cột `source`. Nguồn lạ và nguồn rỗng bị loại.
- Cửa sổ mặc định 14 ngày đến hết `as_of` cộng tối đa 7 ngày pump lịch sử có dòng Gold phù hợp theo ngân sách local. `CG_MLLIB__HISTORY_DAYS=0` tắt phần bổ sung. Job không tải lịch sử từ sàn.
- Holdout là 3 ngày lịch cuối UTC. Loại 30 phút ngay trước mốc chia và mọi phút thuộc vùng sự kiện ở phía đối diện. Không tự lùi holdout khi thiếu dữ liệu. Điểm dương từ −2 đến +10 phút quanh giờ công bố. Vùng rộng từ −10 đến +30 phút dùng để ghép cảnh báo. Bỏ phần mơ hồ khi fit.
- Imputer trung vị, VectorAssembler và StandardScaler chỉ fit trên train. GBT dùng `weightCol` với trọng số dương bằng `max(1, n_neg / n_pos)`. KMeans ưu tiên phút live bình thường, dùng mẫu đối chứng khi không có live. Điểm bất thường là khoảng cách Euclid đến tâm gần nhất. Ngưỡng lấy từ phân vị train, mặc định 0,999.
- Nếu thiếu một lớp, chỉ ghi chẩn đoán KMeans và giữ nguyên hai alias. Nếu không có hai vector bình thường phân biệt, job dừng với lý do rõ ràng.

## Quyết định ở MLflow

1. Kiểm tra `plan.json`, `holdout.json`, `importance.json`, `kmeans.json` và pipeline Spark `model` của run. Chỉ các sự kiện có phút dương thực tế mới vào mẫu số recall. Metric không tính được xuất hiện dưới dạng null trong JSON và được bỏ qua khi log vào MLflow.
2. Xem `pr_auc`, `event_recall`, `precision`, `precision_at_10`, `median_delay_s`, `false_alerts_per_day`. Mỗi phút phát tín hiệu tính một cảnh báo. Precision chỉ xét cảnh báo có thể đối chiếu. Độ trễ lấy cuối phút khớp đầu tiên, chặn dưới bằng 0. Số cảnh báo sai chia theo ngày UTC thực có lịch sử hoặc phút âm được xác nhận. `live_unmatched_per_day` đếm cảnh báo live không khớp theo ngày có live, là chỉ báo tải điều tra.
3. Các tiền tố `rule_`, `kmeans_`, `synthetic_`, `champion_` lần lượt chỉ rule pump-v1 theo cấu hình, khoảng cách cụm, dữ liệu giả và champion được chấm lại. Nếu chỉ có synthetic, metric chung phản ánh lần thử đó và `real_test_events=0`. Không dùng kết quả này cho O6.
4. Mặc định cần ít nhất **2 sự kiện thật**, recall ≥ 0,5, tối đa 5 cảnh báo sai/ngày, tối đa 5 cảnh báo live chưa khớp/ngày khi có live và PR-AUC hợp lệ trên hai lớp. Thiếu nhãn holdout thì giữ nguyên champion. Lần đầu đủ điều kiện có thể khởi tạo champion.
5. Nếu đã có champion, job tải đúng phiên bản và chấm lại trên **cùng holdout**. PR-AUC phải cao hơn. `CG_MLLIB__GATE__MIN_PR_AUC_GAIN` đặt mức tăng tối thiểu. Tham số cũ `max_pr_auc_drop` không cho phép hạ chất lượng. Kiểm tra tag `gate`, `gate_reasons`, `compared_version`, `promoted`. Lỗi registry, model cũ thiếu metadata hoặc mốc train không tương thích làm job báo lỗi và giữ champion.
6. Nếu phải quay lại bản trước, tra `compared_version` và gán lại alias `champion` trong MLflow sau khi xác nhận phiên bản. Mỗi lần chạy GBT tạo version riêng để truy vết.

## Bàn giao R4

Driver cần có `ml/src`, MLflow client, cùng Spark 3.5.3 và URI của registry. Nạp ở driver ngoài từng dòng dữ liệu. Khi đổi model, nạp cả pipeline và metadata của cùng version.

```python
from cg_ml.mllib.registry import load_champion
from cg_ml.mllib.scoring import score_gold
from pyspark.sql import functions as sf

tmp = f"s3a://{cfg['storage']['bucket']}/tmp/ml/mlflow-dfs"
version, model, bundle = load_champion(cfg["mllib"]["model_name"], tmp)
scores = score_gold(model, gold_batch.where("source = 'live'"), bundle).select(
    "symbol",
    "exchange",
    "window_start_ts_us",
    "pump_probability",
    "pump_alert",
    "anomaly_distance",
    "anomaly_alert",
    sf.lit(str(version)).alias("model_version"),
)
```

`score_gold` nhận các cột Gold gốc. Hai cờ độc lập. Ngưỡng GBT mặc định là 0,5. R4 quản lý refresh, checkpoint và ghi Gold/Mongo. Khi chưa có champion, cần bỏ qua lượt chấm điểm hoặc tiếp tục dùng phiên bản tốt gần nhất.

## Kiểm thử cục bộ

```bash
make test-mllib
# Để chạy cả kiểm thử registry SQLite trong venv Python 3.11 có Java 17
.venv/bin/python -m pip install -r requirements-dev.txt pyspark==3.5.3 mlflow==3.18.0 'numpy<2' 'pandas<3' pyarrow
.venv/bin/python -m pytest -q ml/tests/test_mllib_spec.py ml/tests/test_train_mllib_spark.py
```

Các bài kiểm thử dùng Spark local, dữ liệu dựng có cùng các cột Gold cần thiết và dữ liệu R2 tạo. Test registry tự bỏ qua khi thiếu MLflow hoặc SQLAlchemy. Các số đo này kiểm chứng logic, chưa xác nhận hiệu quả trên dữ liệu đã thu thập của nhóm.

### Kết quả kiểm tra bản bàn giao

Bảy test Spark thực thi đạt, gồm registry/champion parity và comparison sklearn trên cùng holdout. Test pure logic bổ sung kiểm tra thiếu bằng chứng sự kiện thật, không dùng live chưa xác minh làm nhãn âm và không hiệu chỉnh ngưỡng bằng test. Kết quả toàn repo và lần retrain hiện tại nằm trong [báo cáo 22/12/2026](../reports/RETRAIN-2026-12-22.md).

Chưa chạy kind hoặc bật lịch promote; snapshot hiện tại bị gate chặn. Không dùng metric synthetic để tuyên bố O6.
