#!/usr/bin/env bash
# =============================================================================
# FILE: infra/k8s/00-cluster/install_k3s_agent.sh
# THUỘC PHẦN: Người 1 – Hạ tầng Kubernetes (Gia nhập máy trạm - Worker/Agent)
#
# NÓ LÀM GÌ:
#   Cài đặt k3s ở chế độ Agent trên các máy ảo phụ (VM2, VM3, VM4) và nối chúng
#   vào máy chủ chỉ huy (VM1). Nếu VM1 là nhạc trưởng, thì các máy chạy script
#   này là những nhạc công thực sự gánh phần nặng nhất: chạy Kafka broker, Flink
#   TaskManager, Spark Executor và lưu trữ dữ liệu Longhorn.
#
# VÌ SAO CẦN:
#   Một máy 8 GB RAM không thể gánh nổi cả Kafka + Flink + Spark + MinIO cùng lúc.
#   Ghép thêm 2–3 máy Agent giúp tổng RAM nâng lên 24–32 GB và chứng minh hệ
#   thống phân tán thật sự (khi rút dây mạng 1 máy Agent, hệ thống vẫn chạy).
#
# ĐẦU VÀO / ĐẦU RA:
#   - Đầu vào (bắt buộc qua biến môi trường):
#     + K3S_URL       : Địa chỉ máy Server, ví dụ https://192.168.56.101:6443
#     + K3S_TOKEN     : Mã bí mật in ra ở cuối bước chạy install_k3s_server.sh
#     + REGISTRY_ADDR : (Tùy chọn) Địa chỉ kho image nội bộ, mặc định lấy IP từ K3S_URL:30500
#   - Đầu ra: Máy hiện tại xuất hiện ở trạng thái `Ready` khi gõ `kubectl get nodes` trên VM1.
#
# CÁCH CHẠY:
#   chmod +x infra/k8s/00-cluster/install_k3s_agent.sh
#   K3S_URL="https://192.168.56.101:6443" K3S_TOKEN="K10..." ./infra/k8s/00-cluster/install_k3s_agent.sh
#
# THUẬT NGỮ:
#   k3s agent  = worker node chuyên nhận container (Pod) từ Server giao xuống để chạy.
#   NODE_TOKEN = "mật khẩu vào cổng" để ngăn máy lạ tự ý xin gia nhập cụm K8s.
# =============================================================================

set -euo pipefail

if [[ -z "${K3S_URL:-}" || -z "${K3S_TOKEN:-}" ]]; then
  echo "LỖI: Bạn phải truyền biến môi trường K3S_URL và K3S_TOKEN!"
  echo "Ví dụ: K3S_URL=https://192.168.56.101:6443 K3S_TOKEN=<token> $0"
  exit 1
fi

AGENT_IP="${AGENT_IP:-$(hostname -I | awk '{print $1}')}"
SERVER_HOST="$(echo "${K3S_URL}" | sed -E 's#https?://([^:/]+).*#\1#')"
REGISTRY_ADDR="${REGISTRY_ADDR:-${SERVER_HOST}:30500}"

echo "=== [1/3] Cài đặt gói phụ trợ cho Longhorn trên máy Agent (${AGENT_IP}) ==="
sudo apt-get update -y
sudo apt-get install -y curl ca-certificates open-iscsi nfs-common
sudo systemctl enable --now iscsid

sudo swapoff -a
sudo sed -i '/ swap / s/^\(.*\)$/#\1/g' /etc/fstab

echo "=== [2/3] Cấu hình tin cậy Local Registry nội bộ (${REGISTRY_ADDR}) ==="
sudo mkdir -p /etc/rancher/k3s
cat <<EOF | sudo tee /etc/rancher/k3s/registries.yaml >/dev/null
mirrors:
  "${REGISTRY_ADDR}":
    endpoint:
      - "http://${REGISTRY_ADDR}"
  "localhost:30500":
    endpoint:
      - "http://${REGISTRY_ADDR}"
EOF

echo "=== [3/3] Cài đặt k3s Agent và nối vào ${K3S_URL} ==="
curl -sfL https://get.k3s.io | K3S_URL="${K3S_URL}" K3S_TOKEN="${K3S_TOKEN}" \
  INSTALL_K3S_EXEC="agent --node-ip=${AGENT_IP}" sh -

echo ""
echo "HOÀN TẤT! Hãy quay lại máy Server (VM1) gõ 'kubectl get nodes' để kiểm tra."
