# R1: Platform & Infra

> Dành cho: thành viên R1 và AI agent của họ. **Đọc `team/00-shared-context.md` trước.**
> Người dự phòng (backup): R2.

## 1. Sứ mệnh

Cung cấp một nền tảng Kubernetes **dựng lại được bằng một lệnh** trên máy cá nhân của từng thành viên: **kind chạy trong WSL2**, không dùng cloud (ADR-0007). Bốn thành viên còn lại chỉ việc `make up-*` rồi deploy code của họ. R1 cũng chịu trách nhiệm chứng minh hệ thống **chịu tải và tự phục hồi** (output O8), và giữ an toàn dữ liệu (backup) vì mọi thứ nằm trên một máy.

## 2. Phạm vi

**Sở hữu (được sửa tự do):** `infra/**`, `.github/**`, `Makefile`, `docs/local-setup.md`, `docs/runbooks/`, `docs/integration/r1-interfaces.md`.

**Phối hợp (sửa qua PR có người liên quan review):**
- `config/base.yaml`, `config/local.yaml` (hostname, port)
- Manifest `k8s/` trong thư mục của R2–R5 (R1 review resource và security, họ sở hữu nội dung)

**Ngoài phạm vi:**
- Logic nghiệp vụ (collector, Flink job, Spark job, API)
- Nội dung contract
- Viết DAG

R1 không viết job thay người khác, nhưng **phải giúp họ chạy được job trên cluster**.

## 3. Môi trường theo giai đoạn

| Phase | R1 làm gì |
|---|---|
| P0–P3 | `LAYOUT=single`: kind 1 node trong WSL2 trên laptop của từng người (16 GB). Mọi thành viên dùng cùng `make up`. **Không** tạo tài nguyên cloud |
| P4–P5 | `LAYOUT=ha` trên **một máy demo** (WSL2 ≥ 24 GB): 1 control plane + 3 worker, Kafka 3 broker RF 3. Cùng manifest và script, chỉ đổi layout |

## 4. Đầu vào (Inputs)

| Input | Từ ai | Dạng | Nếu chưa có |
|---|---|---|---|
| Danh sách topic | `contracts/kafka-topics.yaml` (chung) | YAML → `make gen-topics` | Đã có bản v1 |
| Nhu cầu tài nguyên của từng job (RAM, CPU, số replica) | R2, R3, R4, R5 | Ghi trong README hoặc manifest của họ | Dùng mặc định trong `infra/README.md` §Resource budget |
| Port metrics của từng service | R2, R3, R5 | Port + path `/metrics` | Collector: 9108, Flink: 9249 (prom reporter) |
| Yêu cầu secret (MinIO key, Postgres password) | R2, R4, R5 | Tên biến `CG_*` | Theo `.env.example` |

## 5. Đầu ra (Outputs) và tiêu chí chấp nhận

| Output | Consumer | Tiêu chí chấp nhận |
|---|---|---|
| `make up` (core) | mọi người | Chạy được trên **5/5 laptop** (16 GB), < 15 phút lần đầu, idempotent khi chạy lại; Kafka Ready, 14 topic Ready, MinIO bucket `cg-lake` tồn tại, Postgres có 3 DB |
| `make up-stream`, `up-batch`, `up-serving`, `up-monitoring` | R2–R5 | Mỗi profile có lệnh smoke test trong `docs/local-setup.md` và đều pass |
| Secrets cho job | R2, R4, R5 | K8s Secret `cg-storage-credentials`, `cg-postgres-credentials` trong các namespace cần dùng; không còn password trong manifest của job |
| `make image-*` | mọi người | Build image, tag `dev`, không cần registry. Laptop: `docker build` + `kind load`; VPS (`CLUSTER_DRIVER=kubeadm`): BuildKit ghi thẳng vào containerd |
| Grafana dashboards (O8) | cả nhóm, giảng viên | Ít nhất: Kafka (msg/s theo topic, consumer lag theo group), collectors (msg/s, reconnects), Flink (records/s, checkpoint, backpressure), pods (CPU/RAM), latency end-to-end của detector |
| Layout HA (P4) | mọi người | `make up LAYOUT=ha` trên máy demo: 3 worker, Kafka 3 broker trải trên 3 node, RF 3, min ISR 2; `make smoke LAYOUT=ha` đạt |
| Demo chịu lỗi (P4) | O8 | Trên layout HA: kill 1 Kafka broker (vẫn ghi được với acks=all) và 1 Flink TaskManager khi đang chạy: không mất alert, job phục hồi từ checkpoint, có ảnh chụp Grafana |
| Backup / restore | cả nhóm | `make backup` sao lưu Postgres + MinIO ra `backups/<timestamp>/`, `make restore` khôi phục được vào cụm mới |

## 6. Task board

Trạng thái: `[ ]` chưa làm · `[~]` đang làm · `[x]` xong (kèm link PR).

> Cập nhật 30/11/2026 (branch `feat/INF-r1-platform`): code của mọi task dưới đây đã có và đã qua kiểm tra tĩnh
> (validate CRD theo đúng version đã pin, `terraform validate`, `bash -n`, test logic tạo secret). Đánh dấu `[~]` =
> **code xong, chờ chạy trên cluster thật** (`make up …` + `make smoke`), `[x]` = đã chạy và có bằng chứng.
> Các điểm cần khớp với R2–R5: [docs/integration/r1-interfaces.md](../docs/integration/r1-interfaces.md) §7.

### P0: Khởi động
- [~] **INF-01** CI 2 job (`checks`, `infra`) + `make protect-main` (gh CLI, cần quyền admin repo). Còn thiếu: username thật trong `.github/CODEOWNERS` (M5).
- [~] **INF-02** `make doctor` (công cụ, RAM Docker, port, inotify, vị trí repo) + `docs/local-setup.md` viết lại. Còn: chạy trên 5/5 laptop.

### P1: Nền tảng local
- [~] **INF-03** `infra/versions.env`: pin toàn bộ version đã kiểm chứng tồn tại ngày 30/11/2026 (kind node theo digest, Strimzi 1.3.1, Flink operator 1.16.1, Spark operator 2.6.0, Airflow chart 1.16.0, kps 94.2.2, MLflow 3.18.0…). Strimzi cài bằng Helm OCI, không còn `latest`.
- [~] **INF-04** Kafka Strimzi **v1 API** (v1beta2 đã bị gỡ ở Strimzi 1.x), 1 node, NodePort `localhost:32100`, 14 topic sinh từ contract; smoke test produce/consume trên topic tạm.
- [~] **INF-05** MinIO chuyển sang `pgsty/minio` (image `minio/minio` đã bị xóa khỏi Docker Hub, ADR-0006), mỗi role 1 user quyền tối thiểu; Postgres 3 DB; `make secrets` tạo 11 Secret, đúng tên/key mà R3 (`cg-detector-checkpoints`) và R4 (`cg-batch-env`) đang dùng.
- [~] **INF-06** Flink operator (tạo SA `flink`) + Spark operator (SA `spark-operator-spark`); job mẫu `infra/k8s/smoke/`. Checkpoint Flink: S3 trên MinIO (R3 đã chọn, user `cg-stream`).
- [~] **INF-07** MongoDB + Redis + smoke ping.
- [~] **INF-08** kube-prometheus-stack + PodMonitor Strimzi + quy ước chung "label part-of + port tên `metrics`"; Kafka metrics reporter + Kafka Exporter.
- [~] **INF-09** `make image-<x>` (thêm `detector`, `mlflow`, load vào kind) + `make validate` trong CI (R01–R08).

### P2: Dịch vụ nền cho MVP
- [~] **INF-10** Airflow chart 1.16.0 (Airflow 2.10.5), metadata DB + webserver key từ Secret, tự ghép values của R4 và RBAC của R4 nếu có.
- [~] **INF-11** MLflow 3.18 (image riêng, Postgres backend, artifact proxy, allowed-hosts); Trino tùy chọn (`make up-trino`).
- [~] **INF-12** 3 dashboard as-code (`infra/grafana/build_dashboards.py`): Platform, Kafka, Data pipeline (khớp metric `cg_*` của R2/R3/R5).

### P4: Máy demo, quy mô và chịu lỗi (WSL2, không cloud: ADR-0007)
- [~] **INF-20** WSL2 cho cả nhóm: `infra/local/wslconfig.example` + `wsl.conf.example`, `make doctor` kiểm RAM của WSL, `.wslconfig`, systemd, ổ C:. Còn: chạy trên 5/5 máy.
- [~] **INF-21** Layout `ha`: `infra/local/kind-config.ha.yaml` (1 control plane + 3 worker), `make up LAYOUT=ha`, script báo lỗi nếu layout không khớp cụm đang có.
- [~] **INF-22** `kafka.ha.yaml`: 3 broker trải trên 3 worker (anti-affinity bắt buộc), RF 3, min ISR 2; topic sinh theo layout (`topics.ha.yaml`); smoke kiểm 3 broker nằm trên 3 node khác nhau.
- [ ] **INF-23** Chọn máy demo (≥ 32 GB RAM), đo giới hạn thực tế (số symbol/ngày dữ liệu tối đa) để R4 đặt `data_budget` cho máy demo.
- [~] **INF-24** `make backup` / `make restore` (Postgres dump + dữ liệu MinIO) vì mọi dữ liệu chỉ nằm trên một máy.
- [~] **INF-25** `make chaos-*` (broker, TaskManager, collector, MinIO); trên `ha` script chứng minh ghi 100 message acks=all trong lúc mất broker. Còn: PodDisruptionBudget cho API (sau MLS-03), test tải replay x100 cùng R2/R3.
- [~] **INF-26** Runbook (`docs/runbooks/r1-operations.md`), hướng dẫn WSL2 (`docs/local-setup.md`), giải thích công nghệ `docs/r1/R1_Platform_Infra.html`.

## 7. Quy tắc kỹ thuật riêng

- **Không** đưa secret thật vào git. Secret chỉ nằm trong `.env` (git-ignore) và được `make secrets` đưa vào cụm.
- Mọi pod có `resources.requests/limits`. Mọi tài nguyên có label `app.kubernetes.io/part-of: cryptoguard`.
- Script phải **idempotent** (`helm upgrade --install`, `kubectl apply`) và chạy được trong WSL2 lẫn Linux.
- Thay đổi version operator: ghi vào PR description và báo cả nhóm, vì có thể làm hỏng job của họ.
- `infra/k8s/generated/` chỉ sinh bằng `make gen-topics`, không sửa tay.

## 8. Kiểm thử bắt buộc

- `make down && make up` trên máy sạch, ghi lại thời gian.
- Smoke test của từng profile (`docs/local-setup.md` §3).
- CI: lint + test + kiểm tra file generated luôn xanh.
- P4: chạy `make smoke LAYOUT=ha` trên máy demo; demo chịu lỗi có ảnh chụp và log.

## 9. Cần tìm hiểu

WSL2 (`.wslconfig`, systemd, giới hạn RAM, ổ ảo ext4.vhdx); Kubernetes (Pod, Deployment, StatefulSet, Service/NodePort, PVC, Secret, RBAC, taint/affinity); kind (multi-node); Helm; Strimzi (Kafka, KafkaNodePool, KafkaTopic, listener, RF/ISR); Flink Kubernetes Operator; Kubeflow Spark Operator; kube-prometheus-stack; pg_dump / backup.

## 10. Giao tiếp với các vai trò khác

| Khi nào | Với ai | Nội dung |
|---|---|---|
| Kết thúc INF-04/05 | Tất cả | Thông báo endpoint, cách tạo secret, lệnh smoke test |
| INF-06 | R2, R3 | Template FlinkDeployment chạy được, cách xem log và Flink UI |
| INF-06, INF-10 | R4, R5 | Template SparkApplication, Airflow chạy DAG, service account |
| INF-23 | R4 | Cùng kiểm chứng Iceberg trên GCS |
| Trước buổi demo (P4) | Tất cả | Tập dượt trên máy demo với `LAYOUT=ha`, backup dữ liệu demo |

## 11. Rủi ro và câu hỏi mở

- Laptop 16 GB không đủ chạy song song stream + batch. Giải pháp: profile riêng; ai có máy 32 GB thì làm integration test.
- Image MinIO hoặc chart Airflow thay đổi theo version. Giải pháp: pin version ở INF-03/05/10.
- **Hỏi giảng viên:** có bắt buộc HDFS không? Chạy Kubernetes trong WSL2 (một máy ảo Hyper-V) có được chấp nhận là "chạy trên máy ảo" không?

## 12. Prompt mẫu cho AI agent

> Tôi là R1 (Platform & Infra) của dự án CryptoGuard. Đọc `AGENTS.md`, `team/00-shared-context.md`, `team/01-platform-infra.md`, `infra/README.md`. Làm task **INF-05**: hoàn thiện MinIO + Postgres + Secrets cho các namespace. Chỉ sửa trong `infra/`, `Makefile`, `docs/local-setup.md`. Giữ script idempotent, không đưa secret thật vào git. Kết thúc bằng danh sách lệnh smoke test tôi cần chạy và kết quả mong đợi.
