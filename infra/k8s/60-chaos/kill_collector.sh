#!/usr/bin/env bash
# =============================================================================
# FILE: infra/k8s/60-chaos/kill_collector.sh
# THUỘC PHẦN: Người 1 – Demo Tự phục hồi Pod (Self-Healing / Giai đoạn P4)
#
# NÓ LÀM GÌ:
#   Xóa Pod thu thập giao dịch `collector-binance` (hoặc một sàn bất kỳ truyền vào)
#   để trình diễn cơ chế tự chữa lành (`ReplicaSet self-healing`) của Kubernetes
#   cùng khả năng phát hiện đứt quãng (`cg_collector_gaps_total`) trên Grafana.
#
# VÌ SAO CẦN:
#   Mục 6 (O8 – Dashboard hệ thống) yêu cầu *"có demo pod chết rồi tự phục hồi"*.
#   Đây là bài demo nhanh nhất (chỉ mất ~10 giây), trực quan nhất để mở màn phần
#   kiểm thử chịu lỗi trước khi sang các bài nặng hơn (Kafka & Flink).
#
# ĐẦU VÀO / ĐẦU RA & NHỮNG GÌ CẦN QUAN SÁT KHI DEMO:
#   - Đầu vào: Deployment `collector-binance` đang chạy trong `cryptoguard`.
#   - Quan sát trên Grafana:
#     1. Dashboard O8 Panel 1 (`Collector Throughput`): đường `binance` hẫng xuống
#        vài giây rồi vọt lên bình thường ngay khi Pod mới nối lại WebSocket.
#     2. Dashboard O7 Panel 3 (`Sequence Gaps`): tăng thêm +1 khoảng trống do vài
#        giao dịch diễn ra đúng giây chuyển giao giữa Pod cũ và Pod mới -> chứng
#        minh hệ thống nhận diện trung thực cửa sổ thiếu dữ liệu (`incomplete=true`)!
#
# CÁCH CHẠY:
#   chmod +x infra/k8s/60-chaos/kill_collector.sh
#   ./infra/k8s/60-chaos/kill_collector.sh collector-binance
#
# THUẬT NGỮ:
#   Self-healing = K8s thấy số Pod thực tế (0) nhỏ hơn mong muốn (1) nên tự đẻ Pod mới.
# =============================================================================

set -euo pipefail

NAMESPACE="${NAMESPACE:-cryptoguard}"
COLLECTOR_APP="${1:-collector-binance}"

echo "=== [TRƯỚC SỰ CỐ] Pod của ${COLLECTOR_APP} ==="
kubectl -n "${NAMESPACE}" get pods -l "app=${COLLECTOR_APP}" -o wide

echo ""
echo ">>> ĐANG XÓA POD CỦA ${COLLECTOR_APP} <<<"
kubectl -n "${NAMESPACE}" delete pod -l "app=${COLLECTOR_APP}"

echo ""
echo "=== Chờ Kubernetes ReplicaSet tự tạo Pod mới và kết nối lại WebSocket ==="
kubectl -n "${NAMESPACE}" rollout status "deployment/${COLLECTOR_APP}" --timeout=90s

echo ""
echo "=== [SAU PHỤC HỒI] Pod mới đã lên! Kiểm tra Grafana O8 (Panel 1) & O7 (Panel 3) ==="
kubectl -n "${NAMESPACE}" get pods -l "app=${COLLECTOR_APP}" -o wide
