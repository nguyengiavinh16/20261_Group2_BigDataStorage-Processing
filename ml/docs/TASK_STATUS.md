# R5 task board — 2026-12-22

Chi tiết và bằng chứng cập nhật: [báo cáo HTML R5](../reports/R5_REPORT.html).
Sổ vận hành: [toàn bộ lệnh R5](R5_COMMANDS.md).
Snapshot trước các cập nhật model/dashboard: [R5_REPORT.vi.md](../reports/R5_REPORT.vi.md).
"Code có" không tương đương tiêu chí nghiệm thu phụ thuộc nhóm đã xong.

| Task | Code / tài liệu | Còn chờ |
|---|---|---|
| MLS-01 | protocol + 318 candidates | R3/R4 approve PR |
| MLS-02 | API + wireframe + ADR | review UX; W1 backup không có |
| MLS-03 | indexes + alert cursor API | SLA Mongo thật |
| MLS-04 | Kafka sink live/replay + tests | chạy kind integration |
| MLS-05 | dashboard/WS/case/features | browser + SLA thật |
| MLS-06 | report runner + O6 Gold + MLflow local | replay Kafka R2/R3 |
| MLS-07 | risk page/API + graph | dữ liệu graph multi-hop thật |
| MLS-08 | training + registry + SHAP; đã train demo một ngày trên Gold và lưu cg-pump-model-demo; artifacts local gom vào ml/mlruns/ | dữ liệu ≥3 event days để đánh giá độc lập |
| MLS-08/09 Spark | [Retrain GBT/KMeans, so sánh XGBoost/IsolationForest cùng holdout](MLLIB_RETRAIN.md); đã chạy snapshot local, lưu challenger; [kết quả 22/12](../reports/RETRAIN-2026-12-22.md) | holdout chưa có sự kiện pump thật; thêm nhãn/validation trước tuning hoặc bật promote; kiểm chứng kind và R4 streaming |
| MLS-09 | scoring interface + parity test; model lưu sẵn → điểm replay → API/dashboard; CLI xuất điểm vào Mongo | R3 DET-11 live integration; kiểm chứng kind |
| MLS-10 | O5/O7/Grafana + O6 + slide R5; trang model với KPI, score/threshold, heatmap, SHAP, metrics và phạm vi đánh giá; overview hỗ trợ replay lịch sử | approved v2/model comparison + R1–R4 slides; SLA Mongo/Kafka thật |

Tài liệu và script đã gom vào `docs/`, `scripts/`; package `src/`, input CSV và Dockerfile giữ đường dẫn tích hợp. Các entry point shell cũ vẫn chuyển tiếp. Metadata `source` của Gold được bỏ khi xuất message v1, contract không đổi.
