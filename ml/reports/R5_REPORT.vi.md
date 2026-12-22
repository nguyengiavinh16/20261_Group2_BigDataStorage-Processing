# Báo cáo bàn giao R5 — MLS-01 đến MLS-10

**Bản cập nhật đầy đủ:** [Báo cáo HTML R5](R5_REPORT.html), gồm model đã train,
dashboard, snapshot kiểm thử 402 Python/26 JavaScript và phụ lục lệnh.
[Sổ lệnh R5](../docs/R5_COMMANDS.md). Nội dung bên dưới giữ làm snapshot cũ;
những dòng “chưa train/chưa có model” không còn mô tả trạng thái hiện tại.

**Cập nhật MLS-08:** đã bổ sung training demo cho một ngày pump theo yêu cầu người dùng.
Xem [báo cáo cập nhật](MLS-08-single-day.md); phần thống kê bên dưới là snapshot trước thay đổi này.

Ngày: 15/12/2026. Phạm vi thay đổi: `ml/`, `serving/`. Cấu trúc giữ hai thư mục ở gốc repo.
Không sửa `contracts/`, config chung, Makefile, hạ tầng hoặc code R1–R4. Không commit/push.

## Kết quả có thể chạy

```bash
bash serving/scripts/run-local.sh --data-dir data
```

Mở <http://localhost:8000/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/market>.
Dashboard có feed, case giá/volume và reasons, tra ví, O5 thị trường, O7 chất lượng, link Grafana.
OpenAPI ở `/docs`. Đây là demo offline có dữ liệu Gold thật, dùng mongomock; live tách biệt.
Hướng dẫn kind/Kafka/Mongo: [serving README](../../serving/README.md).

## Dữ liệu và bằng chứng

Nguồn local: `data/gold/*.parquet` đã có trong workspace, đối chiếu cấu trúc `data.zip`.
Không tải lịch sử mới. Export chứa 8.118 feature, lọc 60 giây/complete/binance còn **4.059** cửa sổ,
3 symbol: BTC-USDT, ETH-USDT, GTO-BTC. Có 318 pump cases, nhưng chỉ **1 vụ** có feature quanh sự kiện:
`GTO-BTC:binance:1604419200000000` (03/11/2020 16:00 UTC).
76% cửa sổ đã lọc thiếu volume_z, chủ yếu BTC/ETH chưa đủ baseline.
`has_trade_data` trong danh mục không có nghĩa dữ liệu của cả 318 vụ nằm trong export đính kèm.

[O6 Markdown](attached-data/O6.md) · [O6 JSON](attached-data/O6.json) ·
[smoke/API latency](attached-data/local-verification.json) ·
[MLflow run đã lưu](attached-data/mlflow-verification.json).
O6 ghi run `r5-attached-gold-v1`, SHA256 input, danh sách vụ dùng/bị loại, tham số rule và cửa sổ match.
Kết quả đã log vào MLflow SQLite local `ml/.artifacts/mlflow.db`; binary/artifact local được ignore.

| Version | Phát hiện | Recall | Precision / @10 | Độ trễ event time |
|---|---:|---:|---:|---:|
| pump-v1 | 0/1 | 0% | 0% / 0% | không có alert |
| pump-v2-candidate | 1/1 | 100% | 100% / 100% | 60 giây |
| IsolationForest / XGBoost | chưa train trên export | chưa đo | chưa đo | chưa đo |

Cửa sổ match: −10 đến +30 phút. Khoảng Wilson recall rất rộng: v1 [0%,79,3%], candidate [20,7%,100%].
Candidate 5% price / 0,70 taker là thử nghiệm khai báo trước khi chạy, tham số còn lại kế thừa local config;
không thay rule production hoặc khẳng định tốt hơn trên tổng thể. Một ngày đối chứng GTO được chọn xác định;
mẫu số có 12 ngày-symbol có quan sát, không đồng nghĩa 12 ngày đầy đủ 24 giờ.

Đây là **offline_gold_diagnostic**: Gold có USD conversion cho GTO-BTC. Protocol replay strict USD chưa đổi.
Chưa chứng minh luồng R2 Kafka → R3 Flink → Mongo hoặc khả năng tổng quát của model.
Thiếu >=3 ngày có sự kiện độc lập nên không chia train/val/test bằng random row hay nhân bản sự kiện.

Smoke chạy cùng mapping/validator của sink: 4.059 replay features, 1 replay alert/case, 629 ví có risk ≥0,01,
19 dòng data quality. API alert/wallet validate đúng schema, các endpoint kiểm tra trả 200, live rỗng.
p95 đo 30 request bằng TestClient + mongomock: feed khoảng 2 ms, case khoảng 25 ms, wallet khoảng 2,5 ms;
chi tiết số đo trong JSON. Số đo này không thay thế SLA Mongo/Kafka/UI thật.

## Trạng thái từng nhiệm vụ

| Task | Đã triển khai / kiểm thử | Tiêu chí còn cần nghiệm thu |
|---|---|---|
| MLS-01 | Protocol trong ml/README, import 318 ứng viên từ R4, chọn đối chứng, metric event time | R3/R4 đồng ý protocol trong PR; xác minh coverage nhiều vụ |
| MLS-02 | API.md, ADR + wireframe 3 trang, quyết định JS/SVG + Grafana | Không có `_backup/` W1 trong workspace để đối chiếu; review UX nhóm |
| MLS-03 | Mongo indexes/TTL, alert API cursor và contract test | p95 <300 ms cần đo với Mongo thật; hiện có smoke local |
| MLS-04 | Sink live/replay, schema validation, log/metrics, idempotency, case upsert, commit sau write | Kafka/Mongo integration trên kind chưa chạy khi Docker daemon tắt |
| MLS-05 | Transport api.js, WS arrival order + tuple cursor, feed/case/features, replay UI riêng | UI alert ≤2 s và case <2 s cần browser + cluster thật |
| MLS-06 | Evaluation CLI/MD/JSON/MLflow; version 0 alert vẫn xuất hiện; Gold diagnostic đã chạy | Run end-to-end R2→R3→sink thực, chưa thể gọi báo cáo này là replay Kafka |
| MLS-07 | Wallet risk API/page, graph query có giới hạn, nguồn nhãn và nearest bad | Export hiện không có đường đi từ ví rủi ro qua cạnh; cần R4 bổ sung dữ liệu để demo multi-hop thật |
| MLS-08 | IsolationForest + XGBoost/class weight, split sự kiện/thời gian + purge, TreeSHAP, MLflow registry; unit training test | Export có 1 ngày sự kiện nên chưa train/register model thật; cần ≥3 ngày sự kiện và ≥5 sự kiện test để kết luận |
| MLS-09 | Interface FEATURE_COLUMNS, reload/fallback, offline-online/registry parity test | R3 tích hợp call site DET-11 và xác nhận replay với model thật |
| MLS-10 | O5/O7 UI + Grafana JSON/ServiceMonitor, báo cáo O6, slide R5 và handoff | Chưa có so sánh rule v2 đã duyệt/model trên tập đủ lớn; cần số đo và slide cuối của R1–R4 |

Không đánh dấu các phần phụ thuộc người khác là đã nghiệm thu. Board R5 tại [TASK_STATUS.md](../docs/TASK_STATUS.md);
board chung `team/` được giữ nguyên để thành viên cập nhật qua PR.

## Thay đổi kỹ thuật chính

- Sửa file nạp Parquet về đúng package `cg_serving.load_parquet`; xử lý null, numpy arrays,
  integer timestamp/hops và schema validation. Nạp thêm Gold data quality.
- Bổ sung dashboard transport còn thiếu; REST timeout, WS reconnect, giữ run replay xuyên điều hướng.
- Thêm case_id vào case document; hỗ trợ replay case/feature ở collection riêng và filter một run.
- WebSocket dùng thời điểm sink lưu Mongo thay cho detector timestamp; batch cùng timestamp
  được phân trang bằng tuple để không bỏ sót hoặc kẹt trang đầu.
- Offset auto-store/auto-commit tắt; store/commit sau Mongo write. Message sai vẫn log/đếm rồi tiến offset.
- O5/O7 chỉ đọc/tổng hợp feature có sẵn, không tính lại feature trong API; giới hạn số dòng và báo truncated.
- Tạo manifest kind cho API/live sink/replay sink, init indexes, Prometheus metrics và Grafana JSON.
- Evaluation giữ version không có alert; training nhận cả CSV/Parquet và chống rò nhãn gần nửa đêm.

## Kiểm thử và giới hạn môi trường

- `make test`: **388 passed, 1 skipped, 21 deselected** (16,98 giây ở lần chạy đầy đủ).
- Bộ R5: **131 test** gồm 125 test có sẵn đã sửa/chạy và 6 regression mới.
  Training/MLflow registry/parity trên dữ liệu synthetic chỉ kiểm chứng code.
- Node dashboard: 21 test helper/demo/transport. Kiểm tra mọi static import tồn tại.
- `ruff check .`: qua; `ruff check ml serving` và `ruff format --check ml serving`: qua.
- `make lint test`: bị chặn ở format **39 file ngoài R5**; `make test` được chạy riêng và qua.
  Đề nghị các chủ thư mục format các file của họ bằng phiên bản ruff của nhóm.
- Chưa build image/chạy integration/browser automation: Docker daemon không hoạt động;
  không tạo cloud resources hoặc sửa cấu hình cluster để thay thế bằng môi trường khác.

## Bàn giao liên nhóm

- **R1:** chạy Docker/kind và Kafka/Mongo, deploy `serving/k8s/local.yaml`, scrape ServiceMonitor,
  import `serving/grafana/cryptoguard-r5.json`; thống nhất các key `CG_SERVING__*` vào config chung.
- **R2/R3:** cung cấp replay_run_id và replay alert JSONL/Mongo cho luồng thật; R3 review candidate,
  chạy cùng cohort khi hiệu chỉnh rule và dùng [giao diện model](../docs/MODEL_INTERFACE.md) cho DET-11.
- **R4:** bổ sung feature/baseline cho nhiều vụ trên ≥3 ngày khác nhau cùng ngày đối chứng;
  xác nhận USD conversion/coverage và graph cạnh nếu cần demo đường đi multi-hop.
- **Cả nhóm:** duyệt protocol bằng PR; cung cấp báo cáo/slide phần mình để tổng hợp bản cuối.
  [Slide R5](R5_SLIDES.html) là bản bàn giao với kết quả và trạng thái hiện có, không thay số liệu phần khác.
