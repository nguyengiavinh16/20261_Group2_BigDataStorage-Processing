#!/usr/bin/env bash
# Turn a fresh Ubuntu 24.04 VPS into the CryptoGuard Kubernetes node: kubeadm + containerd, no Docker
# (ADR-0012, docs/vps-setup.md). Run as root from the repo checkout. Every step is idempotent.
# Usage: sudo [ADMIN_USER=r1] infra/vps/bootstrap-node.sh <step>
#   prereqs     swap off, kernel modules, sysctl, base packages
#   containerd  containerd + runc from their releases (Kubernetes 1.36 needs containerd 2.x)
#   kube        kubeadm, kubelet, kubectl from pkgs.k8s.io (held at KUBEADM_K8S_VERSION) + helm HELM_VERSION
#   buildkit    BuildKit daemon writing images into containerd (k8s.io); socket group cg-build
#   init        kubeadm init with infra/vps/kubeadm-config.yaml.tmpl + audit log; kubeconfig for root/ADMIN_USER
#   addons      flannel (CNI) + local-path-provisioner as the default StorageClass
#   harden      SSH keys only, no root login, AllowGroups cg, tunnel ports limited per user, fail2ban, ufw (22 + pod network)
#   all         prereqs containerd kube buildkit init addons   (harden stays a separate, deliberate step)
#   reset       kubeadm reset (deletes the cluster and its PVC data): needs CONFIRM=yes
# Versions: infra/versions.env. Downloads are checked against the published sha256 when there is one.
set -euo pipefail

STEP="${1:?step required: prereqs|containerd|kube|buildkit|init|addons|harden|all|reset}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=../versions.env
source "$ROOT/infra/versions.env"
ADMIN_USER="${ADMIN_USER:-r1}"
ARCH=amd64
WORK=/var/cache/cg-bootstrap
KUBECONFIG_ADMIN=/etc/kubernetes/admin.conf

log() { printf '\n\033[1;34m[bootstrap:%s]\033[0m %s\n' "$STEP" "$*"; }
die() { printf '\033[1;31m[bootstrap]\033[0m %s\n' "$*" >&2; exit 1; }
[ "$(id -u)" -eq 0 ] || die "run as root (sudo)"
mkdir -p "$WORK"

fetch() {  # fetch <url> <dest>: HTTPS only, fail on 404 (bump infra/versions.env then)
  curl -fsSL --proto '=https' --retry 3 -o "$2" "$1" || die "download failed: $1 (version in infra/versions.env still published?)"
}

verify() {  # verify <file> <sha256-file>: the sha256 file may list several assets
  local want
  want=$(grep -E "[ *]$(basename "$1")\$" "$2" | awk '{print $1}' | head -1)
  [ -n "$want" ] || want=$(awk 'NR==1 {print $1}' "$2")
  echo "$want  $1" | sha256sum -c - >/dev/null || die "checksum mismatch: $1"
}

kc() { kubectl --kubeconfig "$KUBECONFIG_ADMIN" "$@"; }

step_prereqs() {
  log "OS checks, swap off, kernel modules, sysctl"
  grep -q 'VERSION_ID="24.04"' /etc/os-release || echo "warning: tested on Ubuntu 24.04 only"
  swapoff -a
  sed -i -E 's@^([^#].*\sswap\s.*)$@# \1  # disabled for kubelet@' /etc/fstab
  printf 'overlay\nbr_netfilter\n' >/etc/modules-load.d/cryptoguard-k8s.conf
  modprobe overlay
  modprobe br_netfilter
  cat >/etc/sysctl.d/90-cryptoguard-k8s.conf <<'EOF'
net.bridge.bridge-nf-call-iptables = 1
net.bridge.bridge-nf-call-ip6tables = 1
net.ipv4.ip_forward = 1
fs.inotify.max_user_instances = 512
fs.inotify.max_user_watches = 524288
EOF
  sysctl --system >/dev/null
  apt-get update -q
  apt-get install -y -q curl ca-certificates gpg apt-transport-https conntrack socat iptables jq git make ufw \
    openssl python3-venv fail2ban unattended-upgrades
}

step_containerd() {
  log "containerd $CONTAINERD_VERSION + runc $RUNC_VERSION"
  local tgz="$WORK/containerd-$CONTAINERD_VERSION-linux-$ARCH.tar.gz"
  local base="https://github.com/containerd/containerd/releases/download/v$CONTAINERD_VERSION"
  fetch "$base/$(basename "$tgz")" "$tgz"
  fetch "$base/$(basename "$tgz").sha256sum" "$tgz.sha256sum"
  verify "$tgz" "$tgz.sha256sum"
  tar -C /usr/local -xzf "$tgz"

  local runc="$WORK/runc.$ARCH"
  fetch "https://github.com/opencontainers/runc/releases/download/v$RUNC_VERSION/runc.$ARCH" "$runc"
  fetch "https://github.com/opencontainers/runc/releases/download/v$RUNC_VERSION/runc.sha256sum" "$WORK/runc.sha256sum"
  verify "$runc" "$WORK/runc.sha256sum"
  install -m 755 "$runc" /usr/local/sbin/runc

  mkdir -p /etc/containerd
  if [ ! -f /etc/containerd/config.toml ]; then
    /usr/local/bin/containerd config default >/etc/containerd/config.toml
  fi
  sed -i 's/SystemdCgroup = false/SystemdCgroup = true/' /etc/containerd/config.toml
  grep -q 'SystemdCgroup = true' /etc/containerd/config.toml \
    || echo "warning: SystemdCgroup not found in config.toml; kubelet reads the driver from the CRI anyway"

  cat >/etc/systemd/system/containerd.service <<'EOF'
[Unit]
Description=containerd container runtime (CryptoGuard VPS)
Documentation=https://containerd.io
After=network.target local-fs.target

[Service]
ExecStartPre=-/sbin/modprobe overlay
ExecStart=/usr/local/bin/containerd
Type=notify
Delegate=yes
KillMode=process
Restart=always
RestartSec=5
LimitNPROC=infinity
LimitCORE=infinity
TasksMax=infinity
OOMScoreAdjust=-999

[Install]
WantedBy=multi-user.target
EOF
  printf 'runtime-endpoint: unix:///run/containerd/containerd.sock\nimage-endpoint: unix:///run/containerd/containerd.sock\n' >/etc/crictl.yaml
  systemctl daemon-reload
  systemctl enable --now containerd
  systemctl restart containerd
  /usr/local/bin/ctr version >/dev/null || die "containerd is not answering"
}

step_kube() {
  log "kubeadm/kubelet/kubectl $KUBEADM_K8S_VERSION (pkgs.k8s.io, held)"
  local minor="${KUBEADM_K8S_VERSION%.*}"
  [ "$minor" = "$KUBERNETES_MINOR" ] || die "KUBEADM_K8S_VERSION $KUBEADM_K8S_VERSION is not on KUBERNETES_MINOR $KUBERNETES_MINOR"
  install -d -m 755 /etc/apt/keyrings
  fetch "https://pkgs.k8s.io/core:/stable:/v$minor/deb/Release.key" "$WORK/k8s-release.key"
  gpg --dearmor --yes -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg "$WORK/k8s-release.key"
  echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/v$minor/deb/ /" \
    >/etc/apt/sources.list.d/kubernetes.list
  apt-get update -q
  local pkg_version
  pkg_version=$(apt-cache madison kubeadm | awk '{print $3}' | grep -E "^${KUBEADM_K8S_VERSION}-" | head -1)
  [ -n "$pkg_version" ] || die "kubeadm $KUBEADM_K8S_VERSION not in the v$minor repo (apt-cache madison kubeadm)"
  apt-mark unhold kubelet kubeadm kubectl >/dev/null 2>&1 || true
  apt-get install -y -q "kubelet=$pkg_version" "kubeadm=$pkg_version" "kubectl=$pkg_version"
  apt-mark hold kubelet kubeadm kubectl >/dev/null
  systemctl enable kubelet

  log "helm $HELM_VERSION"
  local helm_tgz="$WORK/helm-v$HELM_VERSION-linux-$ARCH.tar.gz"
  fetch "https://get.helm.sh/$(basename "$helm_tgz")" "$helm_tgz"
  fetch "https://get.helm.sh/$(basename "$helm_tgz").sha256sum" "$helm_tgz.sha256sum"
  verify "$helm_tgz" "$helm_tgz.sha256sum"
  tar -C "$WORK" -xzf "$helm_tgz" "linux-$ARCH/helm"
  install -m 755 "$WORK/linux-$ARCH/helm" /usr/local/bin/helm
}

step_buildkit() {
  log "BuildKit $BUILDKIT_VERSION (containerd worker, namespace k8s.io, group cg-build)"
  local tgz="$WORK/buildkit-v$BUILDKIT_VERSION.linux-$ARCH.tar.gz"
  fetch "https://github.com/moby/buildkit/releases/download/v$BUILDKIT_VERSION/$(basename "$tgz")" "$tgz"
  tar -C /usr/local -xzf "$tgz" bin/buildctl bin/buildkitd
  groupadd -f cg-build
  mkdir -p /etc/buildkit
  cat >/etc/buildkit/buildkitd.toml <<EOF
# Images land where the kubelet reads them; RUN steps stay unprivileged (no insecure entitlements).
[grpc]
  address = ["unix:///run/buildkit/buildkitd.sock"]
  uid = 0
  gid = $(getent group cg-build | cut -d: -f3)

[worker.oci]
  enabled = false

[worker.containerd]
  enabled = true
  namespace = "k8s.io"
  gc = true
EOF
  cat >/etc/systemd/system/buildkit.service <<'EOF'
[Unit]
Description=BuildKit (CryptoGuard image builds into containerd k8s.io)
After=containerd.service
Requires=containerd.service

[Service]
ExecStart=/usr/local/bin/buildkitd --config /etc/buildkit/buildkitd.toml
Restart=always

[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable --now buildkit
  systemctl restart buildkit
}

render_config() {
  local node_ip sans cidrs
  node_ip=$(ip -4 route get 1.1.1.1 | awk '{for (i = 1; i < NF; i++) if ($i == "src") print $(i + 1)}')
  [ -n "$node_ip" ] || die "cannot find the node IP"
  # 127.0.0.1 in the API certificate: kubectl from a laptop through `ssh -L 6443:127.0.0.1:6443`
  sans="\"$node_ip\", \"$(hostname)\", \"127.0.0.1\", \"localhost\""
  cidrs='"127.0.0.1/32"'      # NodePorts only for SSH tunnels, never on the public IP
  sed -e "s|\${NODE_IP}|$node_ip|g" -e "s|\${NODE_NAME}|$(hostname)|g" \
      -e "s|\${KUBEADM_K8S_VERSION}|$KUBEADM_K8S_VERSION|g" -e "s|\${CERT_SANS}|$sans|g" \
      -e "s|\${NODEPORT_CIDRS}|$cidrs|g" "$ROOT/infra/vps/kubeadm-config.yaml.tmpl" >/etc/kubernetes/cg-kubeadm.yaml
  grep -v '^[[:space:]]*#' /etc/kubernetes/cg-kubeadm.yaml | grep -q '\${' && die "unrendered variable in cg-kubeadm.yaml"
  # Minimal file for `kubeadm kubeconfig user` (infra/vps/users.sh)
  cat >/etc/kubernetes/cg-cluster.yaml <<EOF
apiVersion: kubeadm.k8s.io/v1beta4
kind: ClusterConfiguration
clusterName: cryptoguard
kubernetesVersion: v$KUBEADM_K8S_VERSION
controlPlaneEndpoint: $node_ip:6443
certificatesDir: /etc/kubernetes/pki
EOF
}

install_kubeconfig() {  # install_kubeconfig <user>
  local home
  home=$(getent passwd "$1" | cut -d: -f6) || return 0
  [ -n "$home" ] || return 0
  install -d -m 700 -o "$1" -g "$1" "$home/.kube"
  install -m 600 -o "$1" -g "$1" "$KUBECONFIG_ADMIN" "$home/.kube/config"
  echo "admin kubeconfig -> $home/.kube/config"
}

step_init() {
  mkdir -p /etc/kubernetes/audit /var/log/kubernetes/audit
  install -m 600 "$ROOT/infra/vps/audit-policy.yaml" /etc/kubernetes/audit/policy.yaml
  render_config
  if [ -f "$KUBECONFIG_ADMIN" ]; then
    log "cluster exists: refreshing the API server certificate SANs and kube-proxy nodePortAddresses"
    mv /etc/kubernetes/pki/apiserver.crt /etc/kubernetes/pki/apiserver.key "$WORK/"
    kubeadm init phase certs apiserver --config /etc/kubernetes/cg-kubeadm.yaml
    crictl ps --name kube-apiserver -q | xargs -r crictl stop >/dev/null   # kubelet restarts it
    local end=$((SECONDS + 180))
    sleep 5
    until kc get --raw /readyz >/dev/null 2>&1; do
      [ $SECONDS -lt $end ] || die "API server not ready after the certificate refresh"
      sleep 3
    done
    kubeadm init phase addon kube-proxy --config /etc/kubernetes/cg-kubeadm.yaml
    kc -n kube-system rollout restart daemonset/kube-proxy
  else
    log "kubeadm init (Kubernetes $KUBEADM_K8S_VERSION)"
    kubeadm init --config /etc/kubernetes/cg-kubeadm.yaml
  fi
  install_kubeconfig root
  getent passwd "$ADMIN_USER" >/dev/null && install_kubeconfig "$ADMIN_USER"
  # one node: remove the control-plane taint if an older config left it
  kc taint nodes --all node-role.kubernetes.io/control-plane- >/dev/null 2>&1 || true
}

step_addons() {
  log "flannel $FLANNEL_VERSION + local-path-provisioner $LOCAL_PATH_PROVISIONER_VERSION (default StorageClass)"
  fetch "https://github.com/flannel-io/flannel/releases/download/v$FLANNEL_VERSION/kube-flannel.yml" "$WORK/kube-flannel.yml"
  kc apply -f "$WORK/kube-flannel.yml"
  fetch "https://raw.githubusercontent.com/rancher/local-path-provisioner/v$LOCAL_PATH_PROVISIONER_VERSION/deploy/local-path-storage.yaml" "$WORK/local-path-storage.yaml"
  kc apply -f "$WORK/local-path-storage.yaml"
  kc patch storageclass local-path -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'
  kc wait node --all --for=condition=Ready --timeout=300s
  kc -n local-path-storage rollout status deploy/local-path-provisioner --timeout=300s
  log "node Ready, default StorageClass local-path. Next (as $ADMIN_USER): CLUSTER_DRIVER=kubeadm make up-all"
}

step_harden() {
  local home
  home=$(getent passwd "$ADMIN_USER" | cut -d: -f6) || die "user $ADMIN_USER missing: infra/vps/users.sh add $ADMIN_USER <key.pub> first"
  [ -s "$home/.ssh/authorized_keys" ] || die "$ADMIN_USER has no SSH key: you would lock yourself out"
  id -nG "$ADMIN_USER" | grep -qw sudo || die "$ADMIN_USER is not in group sudo"
  id -nG "$ADMIN_USER" | grep -qw cg || die "$ADMIN_USER is not in group cg"
  log "sshd: keys only, no root login, AllowGroups cg; r2-r5 may tunnel to the UI ports + their Flink port 1808N"
  # The team reaches the UIs through SSH tunnels (docs/vps-setup.md). PermitOpen keeps r2-r5 off the
  # data stores from their laptops (Kafka 32100/32000, Postgres 30432, Mongo 30017, Redis 30379).
  # Each member also gets a personal port 1808N (N = role number) for `kubectl port-forward` of a Flink UI, so two
  # people can open one at the same time (a port on the VPS is shared by every account).
  local ui="30300 30500 30800 30808 30901 6443" permit="" port u blocks=""
  for port in $ui; do permit="$permit 127.0.0.1:$port localhost:$port"; done
  for u in 2 3 4 5; do
    blocks="${blocks}Match User r$u
    PermitOpen$permit 127.0.0.1:1808$u localhost:1808$u
    AllowStreamLocalForwarding no
    GatewayPorts no
"
  done
  cat >/etc/ssh/sshd_config.d/10-cryptoguard.conf <<EOF
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin no
AllowGroups cg
ClientAliveInterval 60

${blocks}Match all
EOF
  sshd -t || die "sshd config invalid, not reloading"
  systemctl try-reload-or-restart ssh   # Ubuntu 24.04 socket-activates sshd; open sessions stay
  log "fail2ban: ban an IP after repeated failed SSH logins"
  printf '[sshd]\nenabled = true\nmaxretry = 5\nbantime = 1h\n' >/etc/fail2ban/jail.d/cryptoguard.local
  systemctl enable --now fail2ban
  systemctl restart fail2ban
  log "ufw: only SSH is open from outside; pods may reach the host"
  # Pod traffic is forwarded by the host; NodePorts are already limited by kube-proxy nodePortAddresses.
  sed -i 's/^DEFAULT_FORWARD_POLICY=.*/DEFAULT_FORWARD_POLICY="ACCEPT"/' /etc/default/ufw
  ufw default deny incoming
  ufw default allow outgoing
  ufw allow OpenSSH
  # Pods reach host services through INPUT: the API server (kubernetes Service -> node:6443),
  # kubelet 10250 and node-exporter 9100 for Prometheus. Without this, operators time out.
  ufw allow from 10.244.0.0/16 comment 'pod network (flannel podSubnet)'
  ufw --force enable
  ufw status verbose
}

step_reset() {
  [ "${CONFIRM:-}" = yes ] || die "deletes the cluster and every PVC: CONFIRM=yes $0 reset (make backup first)"
  kubeadm reset -f
  rm -rf /etc/cni/net.d /etc/kubernetes/cg-*.yaml /opt/local-path-provisioner
  echo "cluster removed. iptables rules are flushed at the next reboot."
}

case "$STEP" in
  prereqs) step_prereqs ;;
  containerd) step_containerd ;;
  kube) step_kube ;;
  buildkit) step_buildkit ;;
  init) step_init ;;
  addons) step_addons ;;
  harden) step_harden ;;
  all) step_prereqs; step_containerd; step_kube; step_buildkit; step_init; step_addons ;;
  reset) step_reset ;;
  *) die "unknown step: $STEP" ;;
esac
