# Bàn giao phần sẵn sàng review — MLS-07 đến MLS-10

Ngày 21/12/2026 · R5 ML, Serving & Evaluation · Python 3.11 · profile `local`.

## Task

**Draft để R1, R3, R4 và R5 review từng phần.** Có thể bàn giao code, giao diện model,
test và bằng chứng local của MLS-07–10 ngay. Trạng thái này chưa có nghĩa cả bốn task
đã nghiệm thu trên Kubernetes hoặc đã có đánh giá model độc lập đủ dữ liệu.

MLS-06 theo dõi riêng: còn cần replay thật có đủ manifest/feature/alert cùng run,
duyệt quy ước BTC và lưu MLflow cho lượt replay đó. Các run training bên dưới
không thay bằng chứng MLS-06. Không lấy kết quả trong PR R3 làm kết quả đã tái hiện trên máy R5.

Tài liệu đi kèm: [lệnh chạy MLS-06–10](../README_COMMANDS.md#mls-06),
[giao diện model cho R3](../MODEL_INTERFACE.md),
[báo cáo đồng bộ R3](MLS-06-10-R3-sync.vi.md), [serving README](../../serving/README.md).
Phần nền tảng/protocol trước đó: [bàn giao MLS-01–05](HANDOFF-MLS-01-05.vi.md).

## Những phần có thể nhận bàn giao ngay

| Task | Phần sẵn sàng review | Người phối hợp | Phần chưa nghiệm thu |
|---|---|---|---|
| MLS-07 | Wallet API/UI, validation contract, logic tìm đường và adapter export cạnh | R4 cung cấp wallet/edge cùng snapshot; R1 cung cấp Mongo | Đường đi trên cạnh thật trong Mongo và dịch vụ kind |
| MLS-08 | Training IF/XGBoost, case study và demo một ngày, report, MLflow local | R4 cung cấp Gold/nhãn đủ coverage; R3 review feature | Model độc lập đủ sự kiện và registry chuẩn `cg-pump-model` |
| MLS-09 | Feature order, scorer, parity test, pin model và quy trình release | R3/DET-11 và R1/image/MLflow | Worker R3 trên cụm phát alert thật có đúng model pin |
| MLS-10 | O5/O7, metric API, dashboard/Grafana và khung báo cáo | R1/monitoring; R3/rule; R4/data quality | O6 cuối trên cùng cohort, dashboard/WS/sink thật và báo cáo/slide cuối |

## MLS-07 — Wallet risk và graph

### Đã có

- `GET /wallets/{address}/risk` trả shape `wallet_risk.v1`, bỏ metadata Mongo.
  Có điểm rủi ro, nguồn nhãn và thông tin ví bẩn gần nhất khi R4 cung cấp.
- UI tra ví và `GET /wallets/{address}/graph`; logic tìm đường được kiểm tra bằng fixture.
- Loader Gold → Mongo và export cạnh từ Spark có kiểm soát snapshot/ngưỡng.
- Smoke trên Gold thật qua TestClient/mongomock: 629 ví được nạp với ngưỡng 0,01;
  endpoint ví kiểm tra trả 200, payload validate contract.

Code chính: [api.py](../../serving/src/cg_serving/api.py),
[graph.py](../../serving/src/cg_serving/graph.py),
[load_parquet.py](../../serving/src/cg_serving/load_parquet.py),
[export_edges.py](../../serving/src/cg_serving/export_edges.py).

### Người nhận kiểm tra

- R4 xác nhận `as_of_date`, địa chỉ viết thường, nguồn nhãn và cạnh cùng snapshot.
- `wallet_edges.parquet` trên đĩa chưa đồng nghĩa cạnh đã có trong Mongo.
  Loader thông thường không tự nạp graph; cần export cạnh phù hợp và xác nhận một đường đi thật.
- HTTP 404 nghĩa là chưa có bản ghi, không phải kết luận ví sạch.
- R1/R5 kiểm tra lại trên Mongo thật; số đo TestClient/mongomock chưa xác nhận SLA trên cụm.

## MLS-08 — Training, case study và MLflow

### Đã có

- IsolationForest và XGBoost, class weight; feature dùng đúng tên/thứ tự của scorer.
- Split theo sự kiện/thời gian; purge sự kiện ở biên split, loại vùng match mơ hồ khỏi negative
  của XGBoost và khỏi PR-AUC. Threshold của mô hình đầy đủ không chọn trên test.
- CLI đọc Gold CSV/Parquet hoặc gói nhãn/URL qua `--dataset-dir`; readiness báo rõ thiếu dữ liệu.
- Case study IF chọn rõ symbol/event, fit trên cửa sổ trước ngày test.
- Demo một ngày lưu riêng `cg-pump-model-demo`; XGBoost được ghi rõ là in-sample,
  `conclusive=false`. IF case study không đăng ký vào registry XGBoost chuẩn.

Code: [training/](../src/cg_ml/training/). Lệnh: [MLS-08](../README_COMMANDS.md#mls-08).

### Bằng chứng hiện có

| Phương án | Phạm vi | Kết quả quan sát | Giới hạn |
|---|---|---|---|
| IF case study GTO-BTC | Train 742 cửa sổ của sáu ngày trước; test 227 cửa sổ ngày 03/11/2020 | Phát hiện 1/1 vụ; precision 2/3 = 66,7%; trễ 60 giây | Một vụ, Gold ngoại tuyến, `conclusive=false` |
| XGBoost demo một ngày | 227 cửa sổ fit, 122 cửa sổ diagnostic | Recall 1/1; precision 92,86% | Sự kiện đã có trong tập fit; không phải test độc lập |
| IF demo cùng ngày | Fit 105 cửa sổ trước sự kiện; chấm 122 cửa sổ diagnostic | Recall 1/1; precision 100% | Một khoảng sự kiện chưa học, khác phạm vi case study ở dòng đầu |

Không so trực tiếp các dòng như cùng một tập test, không cộng số vụ hoặc chọn dòng tốt nhất
để kết luận chất lượng tổng thể. Gold hiện chỉ có một ngày sự kiện có feature;
`--split-mode event_time` dừng đúng dự kiến do chưa đủ ba ngày sự kiện.

### Model có thể bàn giao để thử tích hợp

Đã đọc metadata và nạp lại model thành công trên máy R5:

| Trường | Giá trị |
|---|---|
| Registry local | `sqlite:///ml/.artifacts/mlflow.db` |
| Experiment | `cryptoguard-pump` |
| Model pin | `cg-pump-model-demo/1` |
| Training run | `313e016928c942eda3e261d8665b148f` — `FINISHED` |
| Threshold đã lưu | `0.5` |
| Model source | `models:/m-6276dfb9a23d4f1d944597748b446b13` |
| IF experiment run | `f6b5a3f228c449eaa39f5127483cb644` — `FINISHED` |

Pin `/1` chỉ xác định model trong registry trên máy này; registry khác có thể dùng số version khác.
Model demo dùng để thử giao diện/parity/replay, chưa phải model được phát hành cho luồng live.

## MLS-09 — Giao diện R5 → R3 / DET-11

### Đã có

- Input: một message `symbol_features_1m.v1`; không tính thêm feature từ tương lai.
- Thứ tự: `price_change_pct`, `volume_z`, `taker_buy_ratio`, `log_trade_count`,
  `log_volume_ratio`, `range_pct`, `close_vs_vwap_pct`.
- Output: probability, threshold và `model_version`; `MODEL_SCORE_HIGH` phù hợp `alert.v1`.
- Test so feature vector, probability offline/online, registry round-trip và trường hợp thiếu model.
- Registry có luồng candidate chờ review; release/rollback dùng version đã duyệt.
- R3 đã có loader ghim model khi worker khởi động, image tùy chọn `detector-r5` và giới hạn
  demo chỉ chạy replay. Đổi pin cần worker/run mới.

Nguồn: [MODEL_INTERFACE.md](../MODEL_INTERFACE.md), [scoring.py](../src/cg_ml/scoring.py),
[R3 optional scoring](../../streaming/detector/README.md#optional-r5-scoring).

### R3/R1 cần kiểm tra tiếp

- Worker đọc được registry/artifact và có dependency của target `detector-r5`.
  SQLite trên host chưa tự dùng được trong pod; cần MLflow/MinIO local có endpoint worker truy cập được.
- Dùng đúng pin và threshold, chỉ chấm phút đầy đủ/đúng sàn; bỏ `ALL` và input thiếu theo loader R3.
- Chạy replay mới, kiểm tra `MODEL_SCORE_HIGH`, `model_version`, feature/alert cùng run và nhánh fallback.
- Không tự promote model demo, không coi parity synthetic là đánh giá chất lượng trên sự kiện mới.

## MLS-10 — O5/O7, monitoring và báo cáo

### Đã có

- O5: `/market/summary`, top symbol theo từng sàn, heatmap volume_z theo giờ UTC;
  phân biệt giá trị 0 và giờ thiếu dữ liệu.
- Biểu đồ giá/volume dùng volume USD đã lưu, giữ khoảng trống dữ liệu;
  thống kê cảnh báo tách symbol/sàn.
- O7: `/data-quality`, UI lọc nguồn và ngày; smoke có 19 dòng Gold data quality.
- `/metrics`: counters API/WS, snapshot thị trường/data quality/model/retraining;
  `/retraining/runs` trả danh sách giới hạn, không kèm toàn bộ report lớn.
- Dashboard model đọc score/provenance đã lưu; thể hiện rõ phạm vi in-sample hoặc test.
- Grafana JSON, ServiceMonitor và cấu hình triển khai nằm trong `serving/` để R1 review.

Nguồn: [dashboard/](../../serving/dashboard/), [Grafana](../../serving/grafana/),
[metrics.py](../../serving/src/cg_serving/metrics.py), [lệnh MLS-10](../README_COMMANDS.md#mls-10).

### Chưa bàn giao như kết quả cuối

O6 so rule v1/v2/model cần cùng cohort, ngày đối chứng, chính sách USD và phạm vi metric.
Chưa có đủ bằng chứng replay thật để kết luận; kết quả BTC thử nghiệm phải tách strict USD.
Cần R1 xác nhận Prometheus scrape/Grafana trên kind và R5 kiểm tra UI, WS, sink thật.
HTML tổng hợp hiện ghi trạng thái và bằng chứng local; slide và O6 cuối cần cập nhật sau các bước này.

## Kiểm thử và khả năng chạy lại

- `make lint test`: lint/format đạt, contract 25 passed; toàn bộ Python 735 passed,
  12 skipped, 42 deselected. Test integration chưa chạy không tính là nghiệm thu cụm.
- `node --test serving/dashboard/test`: 34 passed.
- Smoke: 4.059 feature replay, 1 alert/case, 629 ví, 19 dòng O7;
  alert/wallet validate schema, live/replay tách biệt.
- Model demo đã nạp lại từ registry local với đúng pin/threshold.

Bằng chứng local trong `ml/.artifacts/r3-sync-20261221/` gồm `dashboard-smoke.json`,
`isolation-forest/report.json`, `.md`, `.model.joblib`, `.scores.csv`, `single-day-demo.json`
và log kiểm tra. Đây là artifact ngoài Git, không mặc nhiên đi kèm checkout của người nhận.
Log xác nhận cho bản bàn giao này được lưu riêng tại
`ml/.artifacts/handoff-mls07-10-20261221/make-lint-test.log` và `dashboard-tests.log`.

Lệnh kiểm tra code, không mở server:

```bash
make lint test
node --test serving/dashboard/test
bash ml/run.sh -m cg_ml.training.check_data \
  --features data/gold/symbol_features_1m.parquet \
  --events data/incoming/ground_truth.csv --split-mode event_time
```

Lệnh cuối dự kiến exit 1 trên Gold hiện tại; đó là verdict thiếu dữ liệu, không phải lỗi chương trình.
Các lệnh mở UI, nạp Mongo và chạy model nằm trong README_COMMANDS; cần chạy chủ động khi muốn demo.

## Contracts impact và gói bàn giao

- [x] Tài liệu bàn giao không đổi schema, topic, DDL hoặc hàm feature dùng chung.
- [x] Code/README/test trong `ml/` và `serving/` có thể gửi review ngay.
- [x] API/producer mapping được kiểm tra theo schema hiện hành; time giữ integer microseconds UTC.
- [ ] Các bước còn thiếu trong bảng đầu phải được xác nhận trước khi đánh dấu toàn task hoàn tất.

Chia sẻ dữ liệu/model qua kênh artifact của nhóm, không đưa Parquet, DB, ZIP hoặc binary vào Git.
SQLite chỉ chứa metadata, không đủ để nạp model nếu thiếu artifact.
**Run mới hiện trỏ vào `mlruns/1/` ở gốc workspace**, trong đó có cả thư mục run và
`models/m-…/artifacts`. Đường dẫn thật lấy từ `artifact_uri` và model `source` trong MLflow;
không giả định mọi thứ đều nằm ở `ml/mlruns/`, không tự di chuyển thư mục làm hỏng tham chiếu.
Người nhận cần artifact và metadata/endpoint tương ứng; đường dẫn tuyệt đối trên máy R5 chưa portable.

## Đề nghị review

- R4: shape/snapshot wallet, graph edges, Gold USD và coverage/nhãn cho training đầy đủ.
- R3: feature order, model pin/threshold và ranh giới thử nghiệm BTC với strict USD.
- R1: Mongo/MLflow/MinIO, image model, metrics scrape và các kiểm tra trên kind.
- R5: giữ nguyên các giới hạn đánh giá khi viết báo cáo và khi chuyển model demo cho người nhận.

Chưa commit/push hoặc đánh dấu task board chung hoàn tất.
