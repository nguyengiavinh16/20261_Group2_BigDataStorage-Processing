#!/usr/bin/env bash
# =============================================================================
# FILE: infra/k8s/00-cluster/install_k3s_server.sh
# THUỘC PHẦN: Người 1 – Hạ tầng Kubernetes (Khởi tạo máy chủ điều phối - Server)
#
# NÓ LÀM GÌ:
#   Biến máy ảo Ubuntu 22.04 đầu tiên (VM1) thành "nhạc trưởng" (Control Plane +
#   Worker) của cụm Kubernetes bằng bản phân phối gọn nhẹ k3s, đồng thời cài sẵn
#   Helm và thư viện ổ đĩa mạng (open-iscsi) cho Longhorn.
#   Hãy hình dung cụm 3–4 máy ảo là một dàn nhạc: máy chạy script này là người
#   cầm đũa chỉ huy phân việc cho các máy còn lại, đồng thời tự chơi nhạc luôn
#   để tiết kiệm tài nguyên khi nhóm chỉ có 3 VM.
#
# VÌ SAO CẦN:
#   Kubernetes gốc (kubeadm) ngốn ~2 GB RAM chỉ riêng phần quản lý. k3s gói gọn
#   mọi thứ vào 1 file nhị phân ~70 MB, chỉ tốn ~500 MB RAM, cực kỳ hợp với các
#   VM nhỏ (8 GB RAM/máy) của đồ án sinh viên.
#
# ĐẦU VÀO / ĐẦU RA:
#   - Đầu vào: Máy Ubuntu 22.04 mới cài, có quyền sudo và kết nối Internet.
#     Có thể truyền biến môi trường REGISTRY_HOST (mặc định: IP của máy này).
#   - Đầu ra:
#     + Cụm k3s sẵn sàng, file cấu hình tại ~/.kube/config
#     + Công cụ `helm` đã được cài đặt
#     + In ra lệnh mẫu (kèm K3S_URL và K3S_TOKEN) để copy sang các máy Agent.
#
# CÁCH CHẠY:
#   chmod +x infra/k8s/00-cluster/install_k3s_server.sh
#   ./infra/k8s/00-cluster/install_k3s_server.sh
#
# THUẬT NGỮ:
#   k3s server = máy điều phối chính (control-plane) quản lý toàn bộ cụm K8s.
#   servicelb  = bộ cân bằng tải mặc định của k3s (ta tắt đi để dùng MetalLB xịn hơn).
#   open-iscsi = trình điều khiển giúp Longhorn ghép ổ cứng của nhiều VM thành một kho chung.
#   Helm       = "chợ ứng dụng" giúp cài Kafka, MinIO, Grafana trên K8s bằng 1 lệnh.
# =============================================================================

set -euo pipefail

echo "=== [1/5] Cài đặt gói phụ trợ cho Longhorn (open-iscsi, nfs-common) ==="
sudo apt-get update -y
sudo apt-get install -y curl ca-certificates open-iscsi nfs-common jq
sudo systemctl enable --now iscsid

# Tắt swap để Kubernetes tính toán RAM chính xác, tránh pod bị treo ngầm
sudo swapoff -a
sudo sed -i '/ swap / s/^\(.*\)$/#\1/g' /etc/fstab

SERVER_IP="${SERVER_IP:-$(hostname -I | awk '{print $1}')}"
REGISTRY_ADDR="${REGISTRY_ADDR:-${SERVER_IP}:30500}"

echo "=== [2/5] Cấu hình cho phép kéo image từ Local Registry nội bộ (${REGISTRY_ADDR}) ==="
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

echo "=== [3/5] Cài đặt k3s Server trên địa chỉ ${SERVER_IP} ==="
# Tắt servicelb để nhường chỗ cho MetalLB cấp IP thật trong mạng LAN của VM.
# write-kubeconfig-mode=644 để user thường dùng được kubectl không cần gõ sudo.
curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server \
  --node-ip=${SERVER_IP} \
  --tls-san=${SERVER_IP} \
  --disable=servicelb \
  --write-kubeconfig-mode=644" sh -

mkdir -p "$HOME/.kube"
cp /etc/rancher/k3s/k3s.yaml "$HOME/.kube/config"
chmod 600 "$HOME/.kube/config"
export KUBECONFIG="$HOME/.kube/config"

if ! grep -q "KUBECONFIG=" "$HOME/.bashrc"; then
  echo 'export KUBECONFIG="$HOME/.kube/config"' >> "$HOME/.bashrc"
fi

echo "=== [4/5] Cài đặt Helm 3 ==="
if ! command -v helm >/dev/null 2>&1; then
  curl -fsSL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash
fi

echo "=== [5/5] Kiểm tra trạng thái Node và xuất thông tin ghép cụm ==="
kubectl get nodes -o wide

NODE_TOKEN="$(sudo cat /var/lib/rancher/k3s/server/node-token)"
echo ""
echo "======================================================================"
echo "HOÀN TẤT CÀI K3S SERVER!"
echo "Hãy sang từng máy ảo Agent (VM2, VM3...) và chạy lệnh sau:"
echo ""
echo "  K3S_URL=\"https://${SERVER_IP}:6443\" \\"
echo "  K3S_TOKEN=\"${NODE_TOKEN}\" \\"
echo "  REGISTRY_ADDR=\"${REGISTRY_ADDR}\" \\"
echo "  ./infra/k8s/00-cluster/install_k3s_agent.sh"
echo "======================================================================"
