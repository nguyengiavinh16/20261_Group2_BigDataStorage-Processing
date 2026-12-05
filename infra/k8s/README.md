# Hướng dẫn cài đặt cụm Kubernetes từ A đến Z (`infra/k8s/README.md`)

- **FILE:** `infra/k8s/README.md`
- **THUỘC PHẦN:** Người 1 – Hạ tầng Kubernetes (Bàn giao cho cả nhóm tự dựng lại từ đầu)
- **NÓ LÀM GÌ:** Sổ tay hướng dẫn chạy theo đúng thứ tự đánh số (`00` → `10` → `20` → `30` → `40` → `50` → `60`) để dựng hoàn chỉnh cụm CryptoGuard trên 3–4 máy ảo Ubuntu 22.04.
- **VÌ SAO CẦN:** Trong Kubernetes, cài sai thứ tự sẽ gây lỗi dây chuyền (ví dụ: cài Flink trước khi tạo bucket `warehouse` trên MinIO thì Flink sập vì không ghi được checkpoint; cài `monitors-and-rules.yaml` trước `kube-prometheus-stack` thì K8s báo không hiểu `PodMonitor` là gì).
- **ĐẦU VÀO / ĐẦU RA:**
  - Đầu vào: 3 hoặc 4 máy ảo Ubuntu 22.04 (tối thiểu 4 vCPU, 8 GB RAM mỗi máy — xem [`00-cluster/vm_sizing.md`](./00-cluster/vm_sizing.md)).
  - Đầu ra: Toàn bộ hệ thống CryptoGuard chạy phân tán trên K8s, có IP LoadBalancer cho API/Grafana/MinIO.

---

## Thứ tự cài đặt chuẩn (Copy & chạy trên máy `VM1 - k3s server`)

### Bước `00` · Dựng cụm k3s, Mạng MetalLB & Ổ đĩa phân tán Longhorn

```bash
# 1. Trên VM1 (Server): cài k3s server + Helm + cấu hình Local Registry
chmod +x infra/k8s/00-cluster/install_k3s_server.sh infra/k8s/00-cluster/install_k3s_agent.sh
./infra/k8s/00-cluster/install_k3s_server.sh

# 2. Trên VM2, VM3 (và VM4 nếu có): chạy đúng dòng lệnh K3S_URL=... K3S_TOKEN=... vừa in ra ở bước 1!
# Quay lại VM1 kiểm tra mọi node đều Ready:
kubectl get nodes -o wide

# 3. Tạo namespace `cryptoguard` và kho chứa image nội bộ `local-registry` (:30500)
kubectl apply -f infra/k8s/00-cluster/namespace.yaml

# 4. Cài MetalLB và cấp dải IP LAN (NHỚ SỬA dải IP trong metallb-ippool.yaml khớp subnet VM!)
kubectl apply -f https://raw.githubusercontent.com/metallb/metallb/v0.14.8/config/manifests/metallb-native.yaml
kubectl -n metallb-system wait --for=condition=ready pod --all --timeout=120s
kubectl apply -f infra/k8s/00-cluster/metallb-ippool.yaml

# 5. Cài Longhorn để tạo StorageClass `longhorn` (2 bản sao cho cụm VM nhỏ)
helm repo add longhorn https://charts.longhorn.io
helm repo update
helm upgrade --install longhorn longhorn/longhorn \
  --namespace longhorn-system --create-namespace \
  -f infra/k8s/00-cluster/longhorn-values.yaml
kubectl patch storageclass local-path \
  -p '{"metadata": {"annotations":{"storageclass.kubernetes.io/is-default-class":"false"}}}'
```

---

### Bước chuẩn bị cấu hình & mật khẩu (Chạy trước bước `10` và `20`)

```bash
# Tạo Secret mật khẩu từ file mẫu (đổi mật khẩu trong secret.yaml nếu chạy trên cloud công cộng)
cp infra/k8s/40-apps/secret.example.yaml infra/k8s/40-apps/secret.yaml
kubectl apply -f infra/k8s/40-apps/secret.yaml
kubectl apply -f infra/k8s/40-apps/configmap.yaml
```

---

### Bước `10` · Cài đặt Strimzi Kafka (KRaft 3 Brokers) & 13 Topics chuẩn

```bash
# 1. Cài Strimzi Kafka Operator
helm upgrade --install strimzi-kafka-operator \
  oci://quay.io/strimzi-helm/strimzi-kafka-operator \
  --version 0.44.0 \
  --namespace cryptoguard \
  -f infra/k8s/10-kafka/strimzi-values.yaml

# 2. Dựng cụm Kafka 3 node `cryptoguard` (bootstrap: cryptoguard-kafka-bootstrap.cryptoguard.svc:9092)
kubectl apply -f infra/k8s/10-kafka/kafka-cluster.yaml
kubectl -n cryptoguard wait kafka/cryptoguard --for=condition=Ready --timeout=300s

# 3. Tạo toàn bộ 13 KafkaTopic khớp 100% với common/topics.py + bật Kafka UI & Exporter
kubectl apply -f infra/k8s/10-kafka/topics.yaml
kubectl apply -f infra/k8s/10-kafka/kafka-ui.yaml
kubectl apply -f infra/k8s/10-kafka/kafka-exporter.yaml
```

---

### Bước `20` · Cài đặt tầng Lưu trữ (MinIO, Postgres, MongoDB, Redis)

```bash
# 1. MinIO + tạo 3 bucket: bronze, warehouse, mlflow
helm repo add minio https://charts.min.io/
helm repo update
helm upgrade --install minio minio/minio \
  --namespace cryptoguard \
  -f infra/k8s/20-storage/minio-values.yaml
kubectl apply -f infra/k8s/20-storage/minio-buckets-job.yaml
kubectl -n cryptoguard wait --for=condition=complete job/minio-init-buckets --timeout=120s

# 2. PostgreSQL (tự tạo 3 database: iceberg_catalog, airflow, mlflow)
helm upgrade --install postgres oci://registry-1.docker.io/bitnamicharts/postgresql \
  --namespace cryptoguard \
  -f infra/k8s/20-storage/postgres-values.yaml

# 3. MongoDB + chạy init script tạo collection & index từ infra/docker/mongo/init/01_init.js
helm upgrade --install mongodb oci://registry-1.docker.io/bitnamicharts/mongodb \
  --namespace cryptoguard \
  -f infra/k8s/20-storage/mongodb-values.yaml
kubectl -n cryptoguard create configmap mongo-init-script \
  --from-file=01_init.js=infra/docker/mongo/init/01_init.js \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f infra/k8s/20-storage/mongodb-init-job.yaml

# 4. Redis (tra cứu nhanh baseline & wallet_risk)
helm upgrade --install redis oci://registry-1.docker.io/bitnamicharts/redis \
  --namespace cryptoguard \
  -f infra/k8s/20-storage/redis-values.yaml
```

---

### Bước `30` & `40` · Build Image, bật Xử lý Luồng/Batch & Ứng dụng

Xem chi tiết 2 cách nạp image (`local-registry` hoặc `k3s ctr images import`) tại [`00-cluster/vm_sizing.md`](./00-cluster/vm_sizing.md). Sau khi các node đã có image `cryptoguard/{app,flink,mlflow,spark,airflow}:latest`:

```bash
# 1. Cài Flink Kubernetes Operator 1.10 & Spark Operator
helm repo add flink-operator-repo https://downloads.apache.org/flink/flink-kubernetes-operator-1.10.0/
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm repo add apache-airflow https://airflow.apache.org
helm repo update

helm upgrade --install flink-kubernetes-operator flink-operator-repo/flink-kubernetes-operator \
  --namespace cryptoguard -f infra/k8s/30-processing/flink-operator-values.yaml

helm upgrade --install spark-operator spark-operator/spark-operator \
  --namespace cryptoguard -f infra/k8s/30-processing/spark-operator-values.yaml

# 2. Bật MLflow, Collectors, Alert Sink và FastAPI
kubectl apply -f infra/k8s/40-apps/mlflow.yaml
kubectl apply -f infra/k8s/40-apps/collectors.yaml
kubectl apply -f infra/k8s/40-apps/streaming-local.yaml
kubectl apply -f infra/k8s/40-apps/serving.yaml

# 3. Nộp 2 job PyFlink (Normalizer & Detector, checkpoint xuống s3://warehouse/flink-checkpoints)
kubectl apply -f infra/k8s/30-processing/flink-normalizer.yaml
kubectl apply -f infra/k8s/30-processing/flink-detector.yaml

# 4. Cài Airflow (cho Người 4 chạy DAG lịch sử)
helm upgrade --install airflow apache-airflow/airflow \
  --namespace cryptoguard -f infra/k8s/30-processing/airflow-values.yaml
```

---

### Bước `50` · Giám sát (Prometheus, Grafana Dashboards O8/O7, Loki)

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo add grafana https://grafana.github.io/helm-charts
helm repo update

# 1. Cài Loki gom log tập trung
helm upgrade --install loki grafana/loki-stack \
  --namespace monitoring --create-namespace \
  -f infra/k8s/50-monitoring/loki-values.yaml

# 2. Cài kube-prometheus-stack
helm upgrade --install monitoring prometheus-community/kube-prometheus-stack \
  --namespace monitoring --create-namespace \
  -f infra/k8s/50-monitoring/kube-prometheus-stack-values.yaml

# 3. Áp dụng PodMonitor (cổng 9100), ServiceMonitor (9308) và luật báo động PrometheusRule
kubectl apply -f infra/k8s/50-monitoring/monitors-and-rules.yaml

# 4. Đẩy tự động 2 Dashboard O8 & O7 vào Grafana qua ConfigMap
kubectl -n monitoring create configmap cryptoguard-dashboards \
  --from-file=system_o8.json=infra/monitoring/grafana/dashboards/system_o8.json \
  --from-file=data_quality_o7.json=infra/monitoring/grafana/dashboards/data_quality_o7.json \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n monitoring label configmap cryptoguard-dashboards grafana_dashboard=1 --overwrite
```

Xem địa chỉ IP truy cập ngoài trình duyệt:
```bash
kubectl -n cryptoguard get svc api minio-console
kubectl -n monitoring get svc monitoring-grafana
```

---

### Bước `60` · Kiểm thử Chịu lỗi & Stress Test (Giai đoạn P4)

Xem hướng dẫn chi tiết tại [`60-chaos/stress_test.md`](./60-chaos/stress_test.md) và chạy 3 kịch bản tự phục hồi:
```bash
chmod +x infra/k8s/60-chaos/*.sh
./infra/k8s/60-chaos/kill_collector.sh collector-binance
./infra/k8s/60-chaos/kill_kafka_broker.sh cryptoguard-dual-role-2
./infra/k8s/60-chaos/kill_flink_taskmanager.sh flink-detector
```
