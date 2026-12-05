#!/usr/bin/env bash
# =============================================================================
# FILE: infra/k8s/60-chaos/kill_flink_taskmanager.sh
# THUỘC PHẦN: Người 1 – Demo Chịu lỗi Stateful Streaming (Giai đoạn P4)
#
# NÓ LÀM GÌ:
#   Tìm một Pod `TaskManager` đang gánh việc tính toán của Flink (`flink-detector`
#   hoặc `flink-normalizer`) và xóa thẳng tay ngay giữa lúc cửa sổ 1 phút đang
#   cộng dồn khối lượng giao dịch!
#
# VÌ SAO CẦN:
#   Chứng minh giá trị của **RocksDB State + Checkpoint S3 trên MinIO**:
#   - Trong lúc TaskManager chết (~15–30 giây), dữ liệu mới từ sàn không hề mất
#     vì nằm an toàn trong hàng đợi Kafka.
#   - Khi Flink Operator bật TaskManager mới lên, job tự nạp lại ảnh chụp trạng
#     thái (`s3://warehouse/flink-checkpoints/...`), lùi offset Kafka về đúng thời
#     điểm chụp ảnh đó và tính tiếp cửa sổ mà không bỏ sót vụ pump nào!
#
# ĐẦU VÀO / ĐẦU RA & NHỮNG GÌ CẦN QUAN SÁT KHI DEMO:
#   - Đầu vào: `flink-detector` hoặc `flink-normalizer` đang chạy trên K8s.
#   - Quan sát trực tiếp:
#     1. Trên Flink Web UI (cổng 8081): Job chuyển sang `RESTARTING` -> nạp lại
#        checkpoint gần nhất từ MinIO -> xanh lại `RUNNING`.
#     2. Trên Grafana O8: Panel 11 (`Kafka Consumer Lag`) nhích nhẹ lên trong ~20s
#        rồi tụt nhanh về 0 ngay khi TaskManager mới đuổi kịp luồng dữ liệu!
#
# CÁCH CHẠY:
#   chmod +x infra/k8s/60-chaos/kill_flink_taskmanager.sh
#   ./infra/k8s/60-chaos/kill_flink_taskmanager.sh            # mặc định: flink-detector
#   ./infra/k8s/60-chaos/kill_flink_taskmanager.sh flink-normalizer
#
# THUẬT NGỮ:
#   TaskManager = công nhân thực thi code Python/Java và giữ trạng thái cửa sổ.
#   Checkpoint  = bản lưu tiến độ định kỳ mỗi 30 giây xuống MinIO S3.
# =============================================================================

set -euo pipefail

NAMESPACE="${NAMESPACE:-cryptoguard}"
DEPLOYMENT_NAME="${1:-flink-detector}"

echo "=== [1/3] Tìm Pod TaskManager của ${DEPLOYMENT_NAME} ==="
TM_POD="$(kubectl -n "${NAMESPACE}" get pods \
  -l "app=${DEPLOYMENT_NAME},component=taskmanager" \
  -o jsonpath='{.items[0].metadata.name}')"

if [[ -z "${TM_POD}" ]]; then
  echo "Không tìm thấy TaskManager cho ${DEPLOYMENT_NAME}. Hãy kiểm tra 'kubectl -n ${NAMESPACE} get flinkdeployments'."
  exit 1
fi

echo "Đã chọn mục tiêu: ${TM_POD}"
echo ">>> [2/3] XÓA POD TASKMANAGER ${TM_POD} NGAY LÚC ĐANG CHẠY <<<"
kubectl -n "${NAMESPACE}" delete pod "${TM_POD}"

echo ""
echo "=== [3/3] Chờ Flink Operator tạo TaskManager mới & khôi phục từ Checkpoint MinIO ==="
sleep 5
kubectl -n "${NAMESPACE}" wait --for=condition=Ready pod \
  -l "app=${DEPLOYMENT_NAME},component=taskmanager" --timeout=180s

echo ""
echo "HOÀN TẤT! TaskManager mới đã chạy lại và khôi phục state từ s3://warehouse/flink-checkpoints/."
kubectl -n "${NAMESPACE}" get pods -l "app=${DEPLOYMENT_NAME}" -o wide
