# Báo cáo Kiểm chứng Đồ thị Dòng tiền (Elliptic Benchmark)

- Thời điểm chạy: `2026-12-05T10:03:49.921Z`
- Chế độ dữ liệu: `demo_aml_graph`
- Số nút kiểm thử: **180** (nút bẩn mục tiêu: **45**)

| Phương pháp | ROC-AUC | PR-AUC | Precision@10 | Precision@25 |
|---|---:|---:|---:|---:|
| **Taint Multi-hop + PageRank (CryptoGuard)** | **1.0000** | **1.0000** | **1.0000** | **1.0000** |
| Baseline 1-hop Neighbor | 0.6667 | 0.5000 | 1.0000 | 0.6000 |

- Vượt baseline ROC-AUC: **Có**
- Vượt baseline PR-AUC: **Có**
