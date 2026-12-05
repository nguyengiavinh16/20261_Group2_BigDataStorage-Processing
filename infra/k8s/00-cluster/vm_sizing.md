# Quy hoạch cấu hình máy ảo & Phân bổ Pod (`vm_sizing.md`)

- **FILE:** `infra/k8s/00-cluster/vm_sizing.md`
- **THUỘC PHẦN:** Người 1 – Hạ tầng Kubernetes
- **NÓ LÀM GÌ:** Tính toán chi tiết lượng CPU, RAM, ổ cứng cần cho từng máy ảo Ubuntu 22.04 và cách chia các Pod nặng (Kafka, Flink, Spark, MinIO...) lên từng máy sao cho không máy nào bị tràn RAM (`OOMKilled`).
- **VÌ SAO CẦN:** Mục 11 của project brief cảnh báo rủi ro số 1 là *"VM không đủ RAM để chạy toàn bộ stack"*. Bản quy hoạch này là bảng dự toán ngân sách phần cứng trước khi cài.
- **ĐẦU VÀO / ĐẦU RA:** Áp dụng cho cụm **3 VM × 8 GB RAM** (cấu hình MVP tối thiểu = 24 GB RAM) hoặc **4 VM × 8 GB RAM** (cấu hình khuyến nghị = 32 GB RAM khi chạy đồng thời cả Flink, Spark và Monitoring).
- **THUẬT NGỮ:**
  - `requests`: Lượng RAM/CPU tối thiểu K8s "giữ chỗ" riêng cho Pod khi xếp lịch.
  - `limits`: Trần RAM tối đa; vượt quá mức này Pod sẽ bị Linux cắt điện (`OOMKilled`).

---

## 1. Cấu hình phần cứng từng máy ảo (Ubuntu Server 22.04 LTS)

| Máy ảo | Vai trò K8s | vCPU | RAM | Ổ cứng (SSD) | Ghi chú |
|---|---|---:|---:|---:|---|
| **VM1 (`cg-node-1`)** | `k3s server` (Control Plane + Worker nhẹ) | 4 vCPU | 8 GB | 60 GB | Chạy k3s API, Operators, Airflow, API, Grafana, Local Registry |
| **VM2 (`cg-node-2`)** | `k3s agent` (Worker 1) | 4 vCPU | 8 GB | 80 GB | Chạy Kafka-0, Flink JobManager/TaskManager, Postgres, Redis |
| **VM3 (`cg-node-3`)** | `k3s agent` (Worker 2) | 4 vCPU | 8 GB | 80 GB | Chạy Kafka-1, Kafka-2, MinIO, MongoDB, Collectors |
| **VM4 (`cg-node-4`)** *(khuyến nghị)* | `k3s agent` (Worker 3 – Batch/ML) | 4 vCPU | 8 GB | 80 GB | Dành cho Spark Driver/Executors, MLflow, Prometheus + Loki |

> **Mẹo sống còn khi chỉ có 3 VM (24 GB RAM):** Không bật job Batch nặng (`SparkApplication`) cùng lúc với bài Stress Test x100 của Flink. Khi demo luồng Streaming (P2/P4), tắt bớt Airflow scheduler hoặc chờ Spark ETL chạy xong rồi mới bắn tải.

---

## 2. Ngân sách RAM theo nhóm dịch vụ (đã tinh chỉnh cho VM 8 GB)

| Nhóm | Thành phần | Số Pod | RAM Request (tổng) | RAM Limit (tổng) | Gợi ý phân bổ |
|---|---|---:|---:|---:|---|
| **Hệ thống** | Hệ điều hành + k3s + Longhorn + MetalLB | — | ~2.5 GB | ~4.0 GB | Trải đều trên 3–4 VM |
| **10-kafka** | Strimzi Operator + 3 Kafka KRaft nodes + Exporter + UI | 6 | ~3.6 GB | ~5.5 GB | 3 Kafka nodes rải đều VM1, VM2, VM3 |
| **20-storage** | MinIO + Postgres + MongoDB + Redis | 4 | ~1.6 GB | ~3.2 GB | VM2 & VM3 |
| **30-processing** | Flink Operator + JM + 2 TM (hoặc Spark khi chạy batch) + Airflow | 5–6 | ~4.2 GB | ~6.8 GB | VM2, VM3, VM4 |
| **40-apps** | Collectors (2–5 sàn) + Alert Sink + FastAPI + MLflow | 5–8 | ~1.2 GB | ~2.6 GB | VM1 & VM3 |
| **50-monitoring** | Prometheus + Grafana + Loki + Promtail | 5–6 | ~1.5 GB | ~2.8 GB | VM1 & VM4 |
| **TỔNG CỘNG** | **Toàn bộ cụm ở chế độ MVP** | **~26 Pod** | **~14.6 GB** | **~24.9 GB** | **Vừa khít cụm 3×8 GB (dư dả ở 4×8 GB)** |

---

## 3. Hai cách đưa Docker Image của nhóm lên cụm k3s

Các manifest trong `30-processing/` và `40-apps/` dùng tên image chuẩn:
`cryptoguard/app:latest`, `cryptoguard/flink:latest`, `cryptoguard/spark:latest`, `cryptoguard/airflow:latest`, `cryptoguard/mlflow:latest`.

### Cách A (Khuyên dùng khi sửa code nhiều lần): Dùng Local Registry trên VM1

File `namespace.yaml` đã bật sẵn một Docker Registry nội bộ tại `<SERVER_IP>:30500`, và cả 2 script cài k3s đã cấu hình `/etc/rancher/k3s/registries.yaml` để tin cậy địa chỉ `localhost:30500` trỏ thẳng về VM1:

```bash
# Chạy tại gốc repo trên VM1 (hoặc máy build nối cùng mạng LAN):
SERVER_IP="192.168.56.101"

docker build -f infra/docker/python-app/Dockerfile -t localhost:30500/cryptoguard/app:latest .
docker push localhost:30500/cryptoguard/app:latest

docker build -f infra/docker/flink/Dockerfile -t localhost:30500/cryptoguard/flink:latest .
docker push localhost:30500/cryptoguard/flink:latest
```
*(Nếu dùng tag `localhost:30500/cryptoguard/...`, đổi trường `image:` tương ứng hoặc chạy `kubectl set image`.)*

### Cách B (Không cần Registry, giữ nguyên tên `cryptoguard/app:latest`): Nạp trực tiếp bằng `k3s ctr`

Khi demo nhanh và không muốn đổi tên image trong file YAML (`imagePullPolicy: IfNotPresent`), xuất image thành file `.tar` và nạp vào từng node:

```bash
# 1. Build trên máy có Docker:
docker build -f infra/docker/python-app/Dockerfile -t cryptoguard/app:latest .
docker build -f infra/docker/flink/Dockerfile      -t cryptoguard/flink:latest .
docker build -f infra/docker/mlflow/Dockerfile     -t cryptoguard/mlflow:latest .
docker save cryptoguard/app:latest cryptoguard/flink:latest cryptoguard/mlflow:latest -o cg-images.tar

# 2. Chép sang từng VM và nạp thẳng vào containerd của k3s:
scp cg-images.tar ubuntu@192.168.56.102:/tmp/
ssh ubuntu@192.168.56.102 "sudo k3s ctr images import /tmp/cg-images.tar && rm /tmp/cg-images.tar"
```
