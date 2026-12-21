# Retraining — MLS-08/09

Một luồng cho host, Kubernetes Job và Airflow: `cg_ml.retraining`.
Lệnh vận hành nằm ở [README_COMMANDS.md](README_COMMANDS.md); protocol/split/metric ở [README.md](README.md).
Luồng `cg_ml.retrain` cũ đã bỏ, không còn `--incoming`, fine-tune hoặc tự promote.

```text
R2 crawl → R4 Gold + nhãn/đối chứng đã duyệt → snapshot bất biến
  → readiness → train → parity offline/online → policy → MLflow candidate
  → AWAITING_REVIEW → release đã duyệt → champion → R3 ReloadingScorer
```

## Đầu vào và snapshot

- Feature: một Parquet/CSV Gold `symbol_features_1m`, không nhận thư mục Spark part files.
  Bỏ cột lưu trữ `window_start`/`dt`, thêm `schema_version` nếu thiếu, validate từng record
  theo `symbol_features_1m.v1`; chỉ lấy cửa sổ 60 giây, không tự tính lại feature.
- Sự kiện: CSV chuẩn ground truth hoặc Gold dùng `pump_id`/`announce_ts_us`.
- Coverage: khoảng thời gian mà R4 đã kiểm nhãn và ngày đối chứng. Worker không tự gán nhãn
  từ alert và không xác minh độc lập rằng không còn pump ngoài danh sách.
- Revision: định danh thật của Gold/nhãn. File local hoặc URI MinIO dùng abstraction cấu hình chung.

Ví dụ **định dạng** coverage, chưa phải xác nhận dữ liệu thật và chưa đủ ngày để train:

```json
{
  "source": "R4-reviewed-pump-cases-and-controls-REVISION",
  "labels_as_of_ts_us": 1604534400000000,
  "intervals": [{
    "symbol": "GTO-BTC", "exchange": "binance",
    "from_ts_us": 1604361600000000, "to_ts_us": 1604448000000000
  }]
}
```

Interval `[from,to)` dùng integer epoch microseconds UTC, không vượt watermark nhãn và phải chứa
đầy đủ cửa sổ match, kể cả phút cuối. Dữ liệu ngoài coverage bị loại. Snapshot bị từ chối khi
coverage cắt ngang sự kiện hoặc cohort vượt budget/số dòng/kích thước file được cấu hình.

Artifact nội bộ R5: `manifest.json`, `features.jsonl`, `events.csv`, `coverage.json`.
Manifest ghi hash SHA-256, kích thước, revision, snapshot ID và cohort ID; worker xác minh lại
trước khi train. Publish payload trước, manifest sau, `latest.json` cuối cùng.
Worker dùng manifest bất biến; pointer latest chỉ dùng để tìm snapshot.
Đổi revision/computed_at mà không đổi dữ liệu học không gây fit lại.

## Policy và trạng thái

Defaults: `ml/config/retraining.local.yaml`, override `CG_RETRAINING__*` qua `load_config()`.
Data budget lấy từ config chung: local tối đa 10 symbol, 7 ngày mỗi symbol; không tự bật vượt ngân sách.
Các ngưỡng là giá trị khởi đầu kỹ thuật, cần nhóm review trên dữ liệu thật.

1. Readiness: đủ complete/USD/baseline windows, ≥3 ngày pump, ≥5 vụ test và cả hai lớp trong mỗi split.
2. Loại cửa sổ quanh pump bị reject, bỏ vùng nhãn mơ hồ; purge sự kiện thuộc split khác.
3. Fit cùng logic `training.train`, chọn ngưỡng bằng validation, kiểm parity bằng `PumpScorer`.
4. So champion trên cùng test cohort. Nếu không biết lịch sử train/val hoặc đã học qua test mới,
   bỏ qua so sánh. Không suy ra metric từ số lượng nhãn đầu vào.
5. Xét recall, precision, alert sai/ngày và mức hồi quy cho phép; lưu report, SHAP, lineage và policy.
6. Chỉ đăng ký ứng viên đạt policy. Worker không đổi alias `champion`.

| Trạng thái | Ý nghĩa |
|---|---|
| RUNNING | Đang kiểm dữ liệu/train/so sánh/log |
| SKIPPED | Thiếu dữ liệu hoặc chưa so sánh công bằng được |
| REJECTED | Đã train/log nhưng không đạt policy |
| AWAITING_REVIEW | Đã đăng ký ứng viên, chờ duyệt |
| OFFLINE_EVALUATED | Chỉ report/trạng thái local, không lưu model binary |
| PROMOTED | Release đã đổi alias; chưa xác nhận detector đã reload |
| FAILED | Cần điều tra/retry; input hỏng ghi URI/lý do quarantine |

## Retry và phát hành

Run key gồm cohort, policy, rule, code và chế độ offline. Cùng key đã kết thúc trả kết quả cũ.
Offline dùng `FileRuns`; online dùng Mongo `retraining_runs` và lease `retraining_locks`.
Heartbeat gia hạn lease; worker mất quyền không tiếp tục đăng ký/release.
Retry có thể khôi phục artifact MLflow hoàn chỉnh và tìm version theo run ID, tránh fit/đăng ký trùng.
Với lỗi mạng chưa rõ kết quả, đối soát run/version trước khi can thiệp; không xóa lock đang được dùng.

CLI release chỉ nhận ứng viên online đạt policy, kiểm run/version và champion gốc dưới cùng lease.
Champion đổi từ lúc so sánh thì phải đánh giá lại. `previous_champion` ghi version trước đó;
rollback chỉ trỏ về version nhóm đã duyệt. Xóa alias không tắt model đang được detector giữ trong RAM.

## Điểm nối R4/R1/R3

R4 export cohort nhỏ thành một feature object, một events CSV và coverage JSON trong prefix
`tmp/ml/retraining/exports/REVISION/`. Sau khi Gold **và** nhãn/đối chứng đã commit/duyệt,
nối adapter sau các task đó:

```python
from cg_ml.retraining.airflow_adapter import snapshot_operator

snapshot = snapshot_operator(
    "publish_training_snapshot",
    features_uri="s3://cg-lake/tmp/ml/retraining/exports/REVISION/features.parquet",
    events_uri="s3://cg-lake/tmp/ml/retraining/exports/REVISION/events.csv",
    coverage_uri="s3://cg-lake/tmp/ml/retraining/exports/REVISION/coverage.json",
    source_revision="GOLD_SNAPSHOT_ID_AND_LABEL_REVISION",
)
```

URI phải khớp bucket/prefix MinIO trong config; argument có thể nhận Jinja/XCom.
Adapter chỉ phát Dataset readiness sau khi publish thành công. Event Silver xảy ra trước Gold
không phải tín hiệu sẵn sàng train. DAG mặc định paused, không backfill; unpause riêng chưa nối producer.

R1 cung cấp service, image/namespace/RBAC và Secret `cg-ml-storage` giới hạn prefix R5.
Không truyền đường dẫn local host vào pod. Airflow scheduler chỉ thêm adapter điều phối;
model/dependency nặng chạy trong image ML riêng. Review RoleBinding nếu service account khác cấu hình.

R3 tạo `ReloadingScorer` một lần/worker, truyền `SymbolFeatures1m`, ghép reason/model version
khi vượt ngưỡng và cấu hình interval reload. Chưa có model thì dùng rule, nạp lỗi giữ model cũ.
R5 chưa sửa DET-11. API `/retraining/runs` và `/metrics` đọc trạng thái đã lưu; Grafana vẫn xem được
lịch sử khi Job đã thu dọn.

Test dùng dữ liệu giả cho snapshot/hash/budget, readiness, purge, lease/retry, MLflow SQLite,
policy/parity/release. Train trên Gold thật đủ coverage, deploy MinIO/Mongo/Airflow/kind và
R3 live reload vẫn cần xác nhận; test không chứng minh chất lượng phát hiện thực tế.
