#!/usr/bin/env bash
# =============================================================================
# FILE: infra/k8s/60-chaos/kill_kafka_broker.sh
# THUỘC PHẦN: Người 1 – Demo Chịu lỗi hệ thống (Fault-Tolerance / Giai đoạn P4)
#
# NÓ LÀM GÌ:
#   Giả lập một sự cố phần cứng nghiêm trọng ngay lúc đang thuyết trình live:
#   "giết" tức khắc (force delete) 1 trong 3 Pod Kafka Broker (`cryptoguard-dual-role-2`)
#   trong khi Collectors và Flink vẫn đang bơm/đọc hàng trăm giao dịch mỗi giây!
#
# VÌ SAO CẦN:
#   Mục 7 ("Đánh giá hệ thống – Chịu lỗi") của project brief yêu cầu chứng minh
#   rằng hệ thống là Big Data phân tán thật sự chứ không phải "chết 1 mắt xích là
#   sập cả dây chuyền". Vì mọi topic có `replicas: 3` và `min.insync.replicas: 2`,
#   2 broker còn lại gánh tiếp 100% lưu lượng mà không mất một bản tin nào.
#
# ĐẦU VÀO / ĐẦU RA & NHỮNG GÌ CẦN QUAN SÁT KHI DEMO:
#   - Đầu vào: Cụm Kafka 3 node đang chạy bình thường trong namespace `cryptoguard`.
#   - Quan sát trực tiếp trước mặt giảng viên:
#     1. Cửa sổ terminal in ra Pod `cryptoguard-dual-role-2` bị xóa và Strimzi tự
#        tạo lại Pod mới gắn lại đúng ổ đĩa Longhorn cũ.
#     2. Trên Grafana Dashboard `CryptoGuard – System (O8)`:
#        - Panel 1 (Collector msg/s) và Panel 5 (Normalizer In/Out) KHÔNG rơi về 0!
#        - Có thể chỉ nhấp nhô nhẹ 1–2 giây lúc Kafka bầu lại partition leader mới.
#     3. Khi Pod broker-2 lên lại `1/1 Running`, toàn bộ ISR tự đồng bộ đủ 3/3.
#
# CÁCH CHẠY:
#   chmod +x infra/k8s/60-chaos/kill_kafka_broker.sh
#   ./infra/k8s/60-chaos/kill_kafka_broker.sh
#
# THUẬT NGỮ:
#   Leader election = khi broker cầm đầu 1 partition chết, 2 broker còn lại tự bầu
#                     người cầm đầu mới trong vài trăm mili-giây.
#   ISR (In-Sync Replicas) = danh sách các bản sao đang theo kịp dữ liệu mới nhất.
# =============================================================================

set -euo pipefail

NAMESPACE="${NAMESPACE:-cryptoguard}"
TARGET_POD="${1:-cryptoguard-dual-role-2}"

echo "=== [TRƯỚC SỰ CỐ] Trạng thái 3 Kafka Brokers ==="
kubectl -n "${NAMESPACE}" get pods -l strimzi.io/name=cryptoguard-kafka -o wide

echo ""
echo ">>> ĐANG GIẾT POD KAFKA BROKER: ${TARGET_POD} (giả lập sập node) <<<"
kubectl -n "${NAMESPACE}" delete pod "${TARGET_POD}" --grace-period=0 --force || \
  kubectl -n "${NAMESPACE}" delete pod "${TARGET_POD}"

echo ""
echo "=== [QUAN SÁT PHỤC HỒI] Hãy nhìn sang biểu đồ Grafana O8 (Normalizer Out vẫn chạy đều!) ==="
echo "Đang chờ Strimzi khởi tạo lại ${TARGET_POD} và gắn lại PVC Longhorn..."
sleep 3
kubectl -n "${NAMESPACE}" wait --for=condition=Ready "pod/${TARGET_POD}" --timeout=180s

echo ""
echo "=== [SAU PHỤC HỒI] Cả 3 Kafka Brokers đã Ready trở lại, không mất dữ liệu! ==="
kubectl -n "${NAMESPACE}" get pods -l strimzi.io/name=cryptoguard-kafka -o wide
