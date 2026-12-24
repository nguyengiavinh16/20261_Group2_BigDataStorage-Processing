#!/usr/bin/env bash
# Team accounts on the VPS (ADR-0012, docs/vps-setup.md). Run by R1 with sudo, from the repo checkout.
# Usage: sudo infra/vps/users.sh <command> ...
#   add <user> <key.pub>   Linux account (groups cg, cg-build; r1 also sudo), SSH key, personal kubeconfig
#   kubeconfig <user>      (re)issue the personal kubeconfig: client cert CN=<user>, valid CERT_HOURS (720 h)
#   rbac                   apply infra/k8s/rbac/team.yaml (who may write which namespace)
#   apps <user> [app...]   Grafana, Airflow, MinIO console accounts (all, or only the apps named); passwords
#                          -> ~<user>/cryptoguard-credentials.txt. Safe to rerun: existing accounts get a new password
#   revoke <user>          lock the account, drop the SSH key, remove the user from every team binding
#   list                   accounts, groups, certificate expiry
# Users are r1..r5 (= project roles 1-5). A certificate cannot be revoked early: RBAC is the switch.
set -euo pipefail

CMD="${1:?command required: add|kubeconfig|rbac|apps|revoke|list}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=../versions.env
source "$ROOT/infra/versions.env"
CERT_HOURS="${CERT_HOURS:-720}"
export KUBECONFIG=/etc/kubernetes/admin.conf

die() { printf '\033[1;31m[users]\033[0m %s\n' "$*" >&2; exit 1; }
log() { printf '\033[1;34m[users]\033[0m %s\n' "$*"; }
[ "$(id -u)" -eq 0 ] || die "run as root (sudo)"

valid_user() { [[ "$1" =~ ^r[1-5]$ ]] || die "user must be r1..r5 (got '$1')"; }
home_of() { getent passwd "$1" | cut -d: -f6; }
new_password() { openssl rand -base64 24 | tr -d '/+=' | cut -c1-20; }

# Roles in the apps, same split as infra/k8s/rbac/team.yaml
grafana_role() { case "$1" in r1) echo Admin ;; *) echo Editor ;; esac; }
airflow_role() { case "$1" in r1) echo Admin ;; r4 | r5) echo User ;; *) echo Viewer ;; esac; }
minio_policy() { case "$1" in r1) echo consoleAdmin ;; *) echo readonly ;; esac; }
# MinIO access keys need >= 3 characters, so "r1" is rejected: the console login is cg-r1..cg-r5
minio_login() { echo "cg-$1"; }

cmd_kubeconfig() {
  local u="$1" home
  valid_user "$u"
  home=$(home_of "$u")
  [ -n "$home" ] || die "no Linux user $u: run add first"
  install -d -m 700 -o "$u" -g "$u" "$home/.kube"
  kubeadm kubeconfig user --config /etc/kubernetes/cg-cluster.yaml --client-name "$u" --org cg:team \
    --validity-period "${CERT_HOURS}h" >"$home/.kube/config"
  chown "$u:$u" "$home/.kube/config"
  chmod 600 "$home/.kube/config"
  log "$u: kubeconfig valid ${CERT_HOURS} h -> $home/.kube/config"
}

cmd_add() {
  local u="$1" key="$2" home groups=cg,cg-build
  valid_user "$u"
  [ -s "$key" ] || die "public key file $key missing"
  grep -qE '^(ssh-ed25519|ssh-rsa|ecdsa-sha2-nistp[0-9]+) ' "$key" || die "$key is not an SSH public key (send the .pub file)"
  groupadd -f cg
  groupadd -f cg-build
  [ "$u" = r1 ] && groups="$groups,sudo"
  if id "$u" >/dev/null 2>&1; then
    usermod -aG "$groups" "$u"
  else
    useradd -m -s /bin/bash -G "$groups" "$u"
    usermod -p '*' "$u"   # no password, but not "locked": sshd accepts the key whatever UsePAM says
  fi
  [ "$u" = r1 ] && log "r1: set the password sudo will ask for: passwd r1"
  home=$(home_of "$u")
  install -d -m 700 -o "$u" -g "$u" "$home/.ssh"
  install -m 600 -o "$u" -g "$u" "$key" "$home/.ssh/authorized_keys"
  log "$u: Linux account, groups $groups, SSH key installed"
  [ -f /etc/kubernetes/cg-cluster.yaml ] && cmd_kubeconfig "$u" || log "cluster not initialised yet: run 'kubeconfig $u' after bootstrap init"
}

cmd_rbac() {
  # RoleBindings live in the cg-* namespaces: create them first (make up does the same, idempotent)
  kubectl apply -f "$ROOT/infra/k8s/base/namespaces.yaml" >/dev/null
  kubectl apply -f "$ROOT/infra/k8s/rbac/team.yaml"
}

save_credential() {  # save_credential <user> <app> <url> <password> [login, default <user>]
  local home file login="${5:-$1}"
  home=$(home_of "$1")
  file="$home/cryptoguard-credentials.txt"
  touch "$file"
  chown "$1:$1" "$file"
  chmod 600 "$file"
  sed -i "/^$2 /d" "$file"
  printf '%s %s user=%s password=%s\n' "$2" "$3" "$login" "$4" >>"$file"
}

grafana_user() {  # create, or reset the password of an existing user: the file always holds a working password
  local u="$1" pass="$2" admin_user admin_pass pf id rc=0 api=http://127.0.0.1:13000/api
  admin_user=$(kubectl -n cg-monitoring get secret cg-grafana-admin -o jsonpath='{.data.admin-user}' | base64 -d)
  admin_pass=$(kubectl -n cg-monitoring get secret cg-grafana-admin -o jsonpath='{.data.admin-password}' | base64 -d)
  kubectl -n cg-monitoring rollout status deploy/kps-grafana --timeout=180s >/dev/null \
    || { log "grafana: not ready, $u skipped"; return 1; }
  kubectl -n cg-monitoring port-forward svc/kps-grafana 13000:80 >/dev/null 2>&1 &
  pf=$!
  sleep 3
  local gc=(curl -fsS -u "$admin_user:$admin_pass" -H 'Content-Type: application/json')
  id=$("${gc[@]}" "$api/users/lookup?loginOrEmail=$u" 2>/dev/null | jq -r '.id // empty')
  if [ -n "$id" ]; then
    "${gc[@]}" -X PUT -d "{\"password\":\"$pass\"}" "$api/admin/users/$id/password" >/dev/null || rc=1
  else
    id=$("${gc[@]}" -d "{\"name\":\"$u\",\"login\":\"$u\",\"email\":\"$u@cryptoguard.local\",\"password\":\"$pass\"}" \
           "$api/admin/users" | jq -r '.id // empty') || rc=1
    [ -n "$id" ] || rc=1
  fi
  [ "$rc" -eq 0 ] && "${gc[@]}" -X PATCH -d "{\"role\":\"$(grafana_role "$u")\"}" "$api/orgs/1/users/$id" >/dev/null || rc=1
  kill "$pf" 2>/dev/null || true
  [ "$rc" -eq 0 ] || { log "grafana: $u FAILED (Grafana API error)"; return 1; }
  log "grafana: $u ($(grafana_role "$u"))"
}

airflow_user() {  # the password goes through stdin: exec arguments end up in the audit log
  local u="$1" pass="$2" out
  kubectl -n cg-batch rollout status deploy/airflow-webserver --timeout=300s >/dev/null \
    || { log "airflow: webserver not ready, $u skipped"; return 1; }
  # `users create` prints "already exist" and exits 0 for an existing user, which would leave a wrong password in
  # the file: delete first (ignore "not found"), then create with the new password.
  out=$(printf '%s\n' "$pass" | kubectl -n cg-batch exec -i deploy/airflow-webserver -c webserver -- sh -c \
    "read -r P && { airflow users delete --username $u >/dev/null 2>&1 || true; } && \
     airflow users create --username $u --role $(airflow_role "$u") --password \"\$P\" \
       --firstname $u --lastname cryptoguard --email $u@cryptoguard.local" 2>&1) \
    || { log "airflow: $u FAILED: $(tail -n 3 <<<"$out" | tr '\n' ' ')"; return 1; }
  log "airflow: $u ($(airflow_role "$u"))"
}

minio_user() {  # `mc admin user add` on an existing user sets the new secret: rerunning is safe
  local u="$1" pass="$2" pod="cg-user-$1-$RANDOM" overrides out
  # --overrides is a JSON merge patch: the container list is replaced, so env lives here too
  overrides=$(jq -nc --arg n "$pod" --arg img "$MC_IMAGE" --arg u "$(minio_login "$u")" --arg p "$(minio_policy "$u")" '{spec: {containers: [{
    name: $n, image: $img, stdin: true, stdinOnce: true,
    env: [{name: "U", value: $u}, {name: "POLICY", value: $p}],
    command: ["sh", "-c", "read -r P && mc alias set cg http://cg-minio.cg-storage:9000 \"$MINIO_ROOT_USER\" \"$MINIO_ROOT_PASSWORD\" >/dev/null && mc admin user add cg \"$U\" \"$P\" && { mc admin policy attach cg \"$POLICY\" --user \"$U\" || true; }"],
    envFrom: [{secretRef: {name: "cg-minio"}}],
    resources: {requests: {cpu: "50m", memory: "64Mi"}, limits: {memory: "128Mi"}}}]}}')
  out=$(printf '%s\n' "$pass" | kubectl -n cg-storage run "$pod" --rm -i --restart=Never --quiet \
    --pod-running-timeout=3m --image "$MC_IMAGE" --labels app.kubernetes.io/part-of=cryptoguard \
    --overrides "$overrides" 2>&1) \
    || { log "minio: $(minio_login "$u") FAILED: $(tail -n 3 <<<"$out" | tr '\n' ' ')"; return 1; }
  log "minio: $(minio_login "$u") ($(minio_policy "$u"))"
}

cmd_apps() {  # apps <user> [grafana|airflow|minio ...]: default all three; rerun any time, passwords are rotated
  local u="$1" pass app failed=()
  shift
  valid_user "$u"
  [ -n "$(home_of "$u")" ] || die "no Linux user $u: run add first"
  local apps=("$@")
  [ "${#apps[@]}" -gt 0 ] || apps=(grafana airflow minio)
  for app in "${apps[@]}"; do
    pass=$(new_password)
    case "$app" in
      grafana) grafana_user "$u" "$pass" && save_credential "$u" grafana "http://localhost:30300" "$pass" || failed+=(grafana) ;;
      airflow) airflow_user "$u" "$pass" && save_credential "$u" airflow "http://localhost:30808" "$pass" || failed+=(airflow) ;;
      minio) minio_user "$u" "$pass" && save_credential "$u" minio "http://localhost:30901" "$pass" "$(minio_login "$u")" || failed+=(minio) ;;
      *) die "unknown app '$app' (grafana|airflow|minio)" ;;
    esac
  done
  log "$u: passwords in $(home_of "$u")/cryptoguard-credentials.txt (readable by $u only)"
  if [ "${#failed[@]}" -gt 0 ]; then
    printf '\033[1;31m[users]\033[0m %s: FAILED %s, rerun: sudo %s apps %s %s\n' "$u" "${failed[*]}" "$0" "$u" "${failed[*]}" >&2
    return 1
  fi
}

cmd_revoke() {
  local u="$1" home kind ns name
  valid_user "$u"
  if id "$u" >/dev/null 2>&1; then
    usermod -L -e 1 "$u"
    home=$(home_of "$u")
    rm -f "$home/.ssh/authorized_keys" "$home/.kube/config"
    pkill -KILL -u "$u" 2>/dev/null || true
    log "$u: account locked, SSH key and kubeconfig removed"
  fi
  # Drop the user from every team binding (a binding left without subjects is deleted)
  for kind in rolebinding clusterrolebinding; do
    kubectl get "$kind" -A -l app.kubernetes.io/part-of=cryptoguard -o json \
      | jq -r --arg u "$u" '.items[] | select(any(.subjects[]?; .kind == "User" and .name == $u))
          | "\(.metadata.namespace // "-") \(.metadata.name)"' \
      | while read -r ns name; do
          local nsarg=()
          [ "$ns" = - ] || nsarg=(-n "$ns")
          local left
          left=$(kubectl get "$kind" "${nsarg[@]}" "$name" -o json \
                   | jq -c --arg u "$u" '[.subjects[] | select(.kind != "User" or .name != $u)]')
          if [ "$left" = "[]" ]; then
            kubectl delete "$kind" "${nsarg[@]}" "$name" >/dev/null
          else
            kubectl patch "$kind" "${nsarg[@]}" "$name" --type merge -p "{\"subjects\":$left}" >/dev/null
          fi
          log "$u removed from $kind $([ "$ns" = - ] && echo cluster || echo "$ns")/$name"
        done
  done
  log "also remove $u from infra/k8s/rbac/team.yaml, or the next 'rbac' run grants it again"
  log "app accounts (Grafana, Airflow, MinIO) stay: delete them in each UI"
}

cmd_list() {
  local u home
  for u in r1 r2 r3 r4 r5; do
    if ! id "$u" >/dev/null 2>&1; then printf '%-3s  (no account)\n' "$u"; continue; fi
    home=$(home_of "$u")
    local expiry="-"
    if [ -f "$home/.kube/config" ]; then
      expiry=$(grep client-certificate-data "$home/.kube/config" | awk '{print $2}' | base64 -d \
        | openssl x509 -noout -enddate 2>/dev/null | cut -d= -f2)
    fi
    printf '%-3s  groups=%-24s locked=%-3s cert_until=%s\n' "$u" "$(id -nG "$u" | tr ' ' ,)" \
      "$(passwd -S "$u" | awk '{print ($2 == "L") ? "yes" : "no"}')" "$expiry"
  done
}

case "$CMD" in
  add) cmd_add "${2:?user}" "${3:?key.pub}" ;;
  kubeconfig) cmd_kubeconfig "${2:?user}" ;;
  rbac) cmd_rbac ;;
  apps) cmd_apps "${2:?user}" "${@:3}" ;;
  revoke) cmd_revoke "${2:?user}" ;;
  list) cmd_list ;;
  *) die "unknown command: $CMD" ;;
esac
