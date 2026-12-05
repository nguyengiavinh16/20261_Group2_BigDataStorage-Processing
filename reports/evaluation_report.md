# Báo cáo Đánh giá Hệ thống Phát hiện Pump-and-Dump (Output O6)

- Thời điểm đánh giá: `2026-12-05T10:03:48.034Z`
- Nguồn dữ liệu: `demo_time_split_test` (Số ngày đối chứng: **0.312**, số vụ pump thật: **29**)

| Detector | Recall | Precision | F1 | P@5 | P@10 | Delay Median (s) | Delay p95 (s) | False Alerts/ngày |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Rule-based (MVP)** | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 65.3 | 65.3 | 0.00 |
| **Isolation Forest** | 0.9655 | 1.0000 | 0.9825 | 1.0000 | 1.0000 | 65.3 | 65.3 | 0.00 |
| **XGBoost** | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 65.3 | 65.3 | 0.00 |
| **Hybrid (Rule + XGBoost)** | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 65.3 | 65.3 | 0.00 |
