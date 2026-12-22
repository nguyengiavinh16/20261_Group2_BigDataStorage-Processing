#!/usr/bin/env bash
# Preflight check of a laptop (kind) or of the VPS (kubeadm) (INF-02). PASS/WARN/FAIL; exit 1 on any FAIL.
#   make doctor                          laptop: WSL2 + Docker + kind
#   CLUSTER_DRIVER=kubeadm make doctor   VPS: containerd, kubelet, BuildKit, node, NodePort exposure
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=../versions.env
source "$ROOT/infra/versions.env"
# shellcheck source=lib/cluster.sh
source "$ROOT/infra/scripts/lib/cluster.sh"

fails=0
pass() { printf '  \033[32mPASS\033[0m %s\n' "$*"; }
warn() { printf '  \033[33mWARN\033[0m %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; fails=$((fails + 1)); }

echo "== Tools (CLUSTER_DRIVER=$CLUSTER_DRIVER)"
for t in $(cluster_tools) git make; do
  if command -v "$t" >/dev/null; then pass "$t: $(command -v "$t")"; else fail "$t not installed (docs/local-setup.md §1)"; fi
done
if command -v python3.11 >/dev/null; then pass "python3.11"; else warn "python3.11 not found (needed for make dev-install)"; fi
if command -v java >/dev/null; then pass "java (PyFlink/PySpark host runs)"; else warn "java not found (only R2/R3/R4 need it)"; fi
if [ "$CLUSTER_DRIVER" = kind ] && command -v kind >/dev/null; then
  have=$(kind version | grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' | head -1)
  [ "$have" = "$KIND_VERSION" ] && pass "kind $have (pinned)" || warn "kind $have, pinned $KIND_VERSION"
fi

echo "== WSL2 (the whole cluster lives inside this VM, ADR-0007)"
if grep -qi microsoft /proc/version 2>/dev/null; then
  pass "running inside WSL ($(uname -r))"
  grep -qi "WSL2" /proc/version || grep -qi "microsoft-standard" <<<"$(uname -r)" \
    && pass "WSL version 2" || fail "WSL1 detected: wsl --set-version <distro> 2"
  vm_gib=$(awk '/MemTotal/ {print int($2/1024/1024)}' /proc/meminfo)
  if [ "$vm_gib" -ge 22 ]; then pass "WSL memory ${vm_gib} GiB (enough for LAYOUT=ha)"
  elif [ "$vm_gib" -ge 10 ]; then pass "WSL memory ${vm_gib} GiB (LAYOUT=single; ha needs >= 24 GB)"
  elif [ "$vm_gib" -ge 7 ]; then warn "WSL memory ${vm_gib} GiB: raise it in .wslconfig (infra/local/wslconfig.example)"
  else fail "WSL memory ${vm_gib} GiB < 7 GiB: set memory= in %USERPROFILE%\\.wslconfig, then wsl --shutdown"; fi
  winprofile=$(cmd.exe /c "echo %USERPROFILE%" 2>/dev/null | tr -d '\r' || true)
  if [ -n "$winprofile" ] && command -v wslpath >/dev/null; then
    wslcfg="$(wslpath "$winprofile")/.wslconfig"
    if [ -f "$wslcfg" ]; then
      pass ".wslconfig found ($(grep -iE '^\s*memory\s*=' "$wslcfg" | tr -d ' \r' || echo 'no memory= line'))"
    else
      warn "no %USERPROFILE%\\.wslconfig: WSL uses ~50 % of host RAM. Template: infra/local/wslconfig.example"
    fi
  fi
  [ "$(ps -p 1 -o comm= 2>/dev/null)" = systemd ] && pass "systemd enabled" \
    || warn "systemd off: needed for Docker Engine inside WSL (infra/local/wsl.conf.example). OK with Docker Desktop"
else
  pass "native Linux host ($(uname -r)): the VPS setup (docs/vps-setup.md)"
  host_gib=$(awk '/MemTotal/ {print int($2/1024/1024)}' /proc/meminfo 2>/dev/null || echo 0)
  if [ "$host_gib" -ge 40 ]; then pass "host memory ${host_gib} GiB (make up-all + deploy-apps APPS=all)"
  elif [ "$host_gib" -ge 20 ]; then warn "host memory ${host_gib} GiB: run realtime and batch one after the other"
  else fail "host memory ${host_gib} GiB < 20 GiB: too small for the full flow"; fi
  # Docker publishes ports through its own iptables chain, so ufw does not protect them: the kind
  # configs bind every NodePort to 127.0.0.1. Anything on 0.0.0.0 here is reachable from the internet.
  # (kubeadm: kube-proxy opens no socket for NodePorts; checked in the kubeadm section below.)
  if [ "$CLUSTER_DRIVER" = kind ] && command -v ss >/dev/null; then
    exposed=$(ss -ltnH 2>/dev/null | awk '{print $4}' | grep -E '^(0\.0\.0\.0|\[::\]|\*):(3[0-2][0-9]{3})$' || true)
    [ -z "$exposed" ] && pass "no NodePort published on a public address" \
      || fail "NodePorts open to the internet: $(echo "$exposed" | tr '\n' ' ') (kind config must use listenAddress 127.0.0.1)"
  fi
fi

if [ "$CLUSTER_DRIVER" = kubeadm ]; then
  echo "== kubeadm node (ADR-0012)"
  for svc in containerd kubelet buildkit; do
    systemctl is-active --quiet "$svc" && pass "service $svc active" || fail "service $svc not active (sudo infra/vps/bootstrap-node.sh all)"
  done
  if [ -S /run/buildkit/buildkitd.sock ] && [ -w /run/buildkit/buildkitd.sock ]; then
    pass "BuildKit socket writable: make image-* works for $(id -un)"
  else
    fail "cannot write /run/buildkit/buildkitd.sock: add $(id -un) to group cg-build (infra/vps/users.sh add), log in again"
  fi
  if kubectl get --raw /readyz >/dev/null 2>&1; then
    pass "API server reachable as $(kubectl auth whoami -o jsonpath='{.status.userInfo.username}' 2>/dev/null || echo '?')"
    kubectl wait node --all --for=condition=Ready --timeout=5s >/dev/null 2>&1 && pass "node(s) Ready" || fail "a node is not Ready"
    sc=$(kubectl get storageclass -o jsonpath='{.items[?(@.metadata.annotations.storageclass\.kubernetes\.io/is-default-class=="true")].metadata.name}' 2>/dev/null)
    [ -n "$sc" ] && pass "default StorageClass $sc" || fail "no default StorageClass (bootstrap-node.sh addons)"
    npa=$(kubectl -n kube-system get configmap kube-proxy -o jsonpath='{.data.config\.conf}' 2>/dev/null \
            | awk '/^nodePortAddresses:/ {f = 1; sub(/^nodePortAddresses:/, ""); print; next} f && /^- / {print; next} {f = 0}' | tr -d ' []-' | tr '\n' ,)
    case "$npa" in
      "" | *null*) fail "kube-proxy nodePortAddresses unset: every NodePort answers on the public IP (bootstrap-node.sh init)" ;;
      *0.0.0.0/0*) fail "kube-proxy nodePortAddresses includes 0.0.0.0/0: NodePorts are public" ;;
      *) pass "NodePorts limited to ${npa%,}" ;;
    esac
  else
    fail "API server not reachable with $(kubectl config current-context 2>/dev/null || echo 'no kubeconfig') (~/.kube/config from users.sh)"
  fi
  command -v ufw >/dev/null && { sudo -n ufw status 2>/dev/null | grep -q "Status: active" && pass "ufw active" \
    || warn "ufw not active or no sudo (bootstrap-node.sh harden)"; }
fi

if [ "$CLUSTER_DRIVER" = kind ]; then
echo "== Docker"
if docker info >/dev/null 2>&1; then
  flavor=$(docker info --format '{{.OperatingSystem}}' 2>/dev/null)
  pass "docker daemon reachable ($flavor)"
  mem=$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo 0)
  gib=$((mem / 1024 / 1024 / 1024))
  if [ "$gib" -ge 12 ]; then pass "docker memory ${gib} GiB"
  elif [ "$gib" -ge 8 ]; then warn "docker memory ${gib} GiB: run one profile at a time (stream OR batch)"
  else fail "docker memory ${gib} GiB < 8 GiB (raise memory= in .wslconfig, then wsl --shutdown)"; fi
  cpus=$(docker info --format '{{.NCPU}}' 2>/dev/null || echo 0)
  [ "$cpus" -ge 4 ] && pass "docker CPUs $cpus" || warn "docker CPUs $cpus (< 4 is slow: processors= in .wslconfig)"
else
  fail "docker daemon not reachable (start Docker Desktop with WSL integration, or: sudo systemctl start docker)"
fi
fi

echo "== Disk"
free_gb=$(df -Pk "$HOME" | awk 'NR==2 {print int($4/1024/1024)}')
[ "${free_gb:-0}" -ge 40 ] && pass "free disk ${free_gb} GB" || warn "free disk ${free_gb} GB (< 40 GB: images + PVCs fill it fast)"
if grep -qi microsoft /proc/version 2>/dev/null && [ -d /mnt/c ]; then
  cfree=$(df -Pk /mnt/c | awk 'NR==2 {print int($4/1024/1024)}')
  [ "${cfree:-0}" -ge 40 ] && pass "Windows C: free ${cfree} GB (the WSL virtual disk grows there)" \
    || warn "Windows C: free ${cfree} GB: the WSL disk (ext4.vhdx) lives on C:, keep >= 40 GB free"
fi

echo "== Environment"
case "$ROOT" in
  /mnt/*) warn "repo under $ROOT: move it into the WSL filesystem (~/code/...) for 5-10x faster I/O" ;;
  *) pass "repo location $ROOT" ;;
esac
[ -f "$ROOT/.env" ] && pass ".env present" || warn ".env missing: cp .env.example .env (make secrets also creates it)"
if [ -r /proc/sys/fs/inotify/max_user_instances ]; then
  inst=$(cat /proc/sys/fs/inotify/max_user_instances)
  [ "$inst" -ge 512 ] && pass "inotify max_user_instances $inst" \
    || warn "inotify max_user_instances $inst < 512: kind pods may crash ('too many open files'). Fix: sudo sysctl fs.inotify.max_user_instances=512"
fi

if [ "$CLUSTER_DRIVER" = kind ]; then
echo "== Ports (must be free before 'make up', or already used by kind)"
kind_running=0
grep -qx cryptoguard < <(kind get clusters 2>/dev/null) && kind_running=1
for p in 32100 32000 32001 32002 30900 30901 30432 30017 30379 30500 30300 30808 30800 30880; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
    exec 3>&- 3<&-
    [ "$kind_running" = 1 ] && pass "port $p in use by the cryptoguard cluster" || fail "port $p already in use by another program"
  else
    pass "port $p free"
  fi
done
fi

echo
if [ "$fails" -eq 0 ]; then echo "doctor: OK"; else echo "doctor: $fails problem(s)"; exit 1; fi
