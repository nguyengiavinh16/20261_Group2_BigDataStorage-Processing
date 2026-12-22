#!/usr/bin/env bash
# Acceptance checks per profile (team/01 §5). Prints PASS/FAIL per check, exit 1 if anything failed.
# Usage: [LAYOUT=single|ha] smoke-test.sh core|stream|batch|serving|mlflow|monitoring|all
set -uo pipefail
PROFILE="${1:-core}"
LAYOUT="${LAYOUT:-single}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
case "$LAYOUT" in
  single) TOPICS="$ROOT/infra/k8s/generated/topics.local.yaml" ;;
  ha) TOPICS="$ROOT/infra/k8s/generated/topics.ha.yaml" ;;
  *) echo "LAYOUT must be single or ha"; exit 2 ;;
esac
# shellcheck source=../versions.env
source "$ROOT/infra/versions.env"

fails=0
pass() { printf '  \033[32mPASS\033[0m %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; fails=$((fails + 1)); }
check() {  # check "description" command...
  local desc="$1"; shift
  if "$@" >/dev/null 2>&1; then pass "$desc"; else fail "$desc"; fi
}
wait_for() {  # wait_for <seconds> <expected> <command...>: poll until command output equals expected
  local timeout="$1" want="$2"; shift 2
  local end=$((SECONDS + timeout)) got=""
  while [ $SECONDS -lt $end ]; do
    got=$("$@" 2>/dev/null || true)
    [ "$got" = "$want" ] && return 0
    case "$got" in FAILED|ERROR|SUBMISSION_FAILED) echo "$got"; return 1 ;; esac
    sleep 5
  done
  echo "last state: ${got:-<none>}"; return 1
}
tcp_open() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

smoke_core() {
  echo "== core"
  check "Kafka cg-kafka Ready" kubectl -n cg-kafka wait kafka/cg-kafka --for=condition=Ready --timeout=10s
  local want got
  want=$(grep -c '^kind: KafkaTopic' "$TOPICS")
  got=$(kubectl -n cg-kafka get kafkatopic -l app.kubernetes.io/part-of=cryptoguard \
        -o jsonpath='{range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' | grep -c True)
  [ "$got" = "$want" ] && pass "all $want contract topics Ready" || fail "topics Ready: $got/$want"
  if [ "$LAYOUT" = ha ]; then
    local nodes
    nodes=$(kubectl -n cg-kafka get pod -l strimzi.io/broker-role=true -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | sort -u | wc -l)
    [ "$nodes" -eq 3 ] && pass "3 Kafka brokers on 3 different worker nodes" || fail "brokers spread over $nodes node(s), want 3"
  fi

  # produce/consume round trip on a throw-away topic (never pollutes contract topics)
  kubectl apply -f - >/dev/null <<'EOF'
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata: {name: cg-smoke, namespace: cg-kafka, labels: {strimzi.io/cluster: cg-kafka}}
spec: {partitions: 1, replicas: 1, config: {retention.ms: 600000, min.insync.replicas: 1}}
EOF
  kubectl -n cg-kafka wait kafkatopic/cg-smoke --for=condition=Ready --timeout=60s >/dev/null 2>&1
  local msg pod
  msg="smoke-$RANDOM-$(date +%s)"
  pod=$(kubectl -n cg-kafka get pod -l strimzi.io/broker-role=true -o jsonpath='{.items[0].metadata.name}')
  kubectl -n cg-kafka exec "$pod" -c kafka -- sh -c \
    "echo $msg | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server cg-kafka-kafka-bootstrap:9092 --topic cg-smoke" >/dev/null 2>&1
  if grep -q "$msg" < <(kubectl -n cg-kafka exec "$pod" -c kafka -- /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server cg-kafka-kafka-bootstrap:9092 --topic cg-smoke --from-beginning \
      --max-messages 50 --timeout-ms 20000 2>/dev/null); then
    pass "Kafka produce/consume round trip (in-cluster)"
  else
    fail "Kafka produce/consume round trip (in-cluster)"
  fi
  kubectl -n cg-kafka delete kafkatopic cg-smoke --ignore-not-found >/dev/null
  check "Kafka bootstrap reachable from host (localhost:32100)" tcp_open 32100

  check "Postgres ready" kubectl -n cg-storage rollout status deploy/cg-postgres --timeout=10s
  local dbs
  dbs=$(kubectl -n cg-storage exec deploy/cg-postgres -- sh -c 'psql -U "$POSTGRES_USER" -tAc "select datname from pg_database"' 2>/dev/null)
  for db in iceberg_catalog mlflow airflow; do
    grep -qx "$db" <<<"$dbs" && pass "Postgres database $db" || fail "Postgres database $db"
  done

  check "MinIO ready" kubectl -n cg-storage rollout status deploy/cg-minio --timeout=10s
  check "MinIO reachable from host (localhost:30900)" curl -fsS http://localhost:30900/minio/health/ready
  # least privilege: user cg-stream may write flink/* and must be DENIED on bronze/*
  local overrides
  overrides=$(cat <<EOF
{"spec":{"containers":[{"name":"cg-smoke-mc","image":"$MC_IMAGE","envFrom":[{"secretRef":{"name":"cg-detector-checkpoints"}}],
"command":["sh","-ec","mc alias set s http://cg-minio.cg-storage:9000 \"\$AWS_ACCESS_KEY_ID\" \"\$AWS_SECRET_ACCESS_KEY\" >/dev/null; echo ok | mc pipe s/cg-lake/flink/_smoke/ok >/dev/null; mc rm s/cg-lake/flink/_smoke/ok >/dev/null; if echo no | mc pipe s/cg-lake/bronze/_smoke/denied >/dev/null 2>&1; then echo LEAK; exit 3; fi; echo LEAST_PRIVILEGE_OK"]}]}}
EOF
)
  if grep -q LEAST_PRIVILEGE_OK < <(kubectl -n cg-stream run cg-smoke-mc --rm -i --restart=Never --quiet --image "$MC_IMAGE" \
      --overrides "$overrides" 2>/dev/null); then
    pass "MinIO least privilege (cg-stream: flink/ write OK, bronze/ write DENIED)"
  else
    fail "MinIO least privilege (cg-stream)"
    kubectl -n cg-stream delete pod cg-smoke-mc --ignore-not-found >/dev/null 2>&1
  fi
  for s in cg-ingest/cg-ingest-env cg-stream/cg-detector-checkpoints cg-stream/cg-stream-env cg-batch/cg-batch-env \
           cg-batch/cg-mlflow-env cg-batch/airflow-metadata; do
    check "secret $s" kubectl -n "${s%%/*}" get secret "${s#*/}"
  done
}

smoke_stream() {
  echo "== stream"
  check "Flink operator ready" kubectl -n cg-stream rollout status deploy/flink-kubernetes-operator --timeout=10s
  check "service account cg-stream/flink" kubectl -n cg-stream get serviceaccount flink
  kubectl apply -f "$ROOT/infra/k8s/smoke/flink-smoke.flinkdeployment.yaml" >/dev/null
  if wait_for 300 RUNNING kubectl -n cg-stream get flinkdeployment cg-flink-smoke -o jsonpath='{.status.jobStatus.state}'; then
    pass "FlinkDeployment smoke job RUNNING"
  else
    fail "FlinkDeployment smoke job RUNNING"
  fi
  kubectl -n cg-stream delete flinkdeployment cg-flink-smoke --ignore-not-found >/dev/null
}

smoke_batch() {
  echo "== batch"
  check "Spark operator controller ready" kubectl -n cg-batch rollout status deploy/spark-operator-controller --timeout=10s
  kubectl -n cg-batch delete sparkapplication cg-spark-pi --ignore-not-found >/dev/null
  kubectl apply -f "$ROOT/infra/k8s/smoke/spark-pi.sparkapplication.yaml" >/dev/null
  if wait_for 420 COMPLETED kubectl -n cg-batch get sparkapplication cg-spark-pi -o jsonpath='{.status.applicationState.state}' \
     && grep -q "Pi is roughly" < <(kubectl -n cg-batch logs cg-spark-pi-driver 2>/dev/null); then
    pass "SparkApplication SparkPi COMPLETED"
  else
    fail "SparkApplication SparkPi COMPLETED"
  fi
  kubectl -n cg-batch delete sparkapplication cg-spark-pi --ignore-not-found >/dev/null
  if helm -n cg-batch status airflow >/dev/null 2>&1; then
    check "Airflow UI http://localhost:30808/health" curl -fsS http://localhost:30808/health
  else
    echo "  SKIP Airflow (not installed: make image-airflow up-batch)"
  fi
}

smoke_serving() {
  echo "== serving"
  local ok
  ok=$(kubectl -n cg-serving exec deploy/cg-mongo -- mongosh --quiet --eval 'db.runCommand({ping:1}).ok' 2>/dev/null)
  [ "$ok" = "1" ] && pass "MongoDB ping" || fail "MongoDB ping"
  ok=$(kubectl -n cg-serving exec deploy/cg-redis -- redis-cli ping 2>/dev/null)
  [ "$ok" = "PONG" ] && pass "Redis ping" || fail "Redis ping"
  check "MongoDB reachable from host (localhost:30017)" tcp_open 30017
  check "Redis reachable from host (localhost:30379)" tcp_open 30379
}

smoke_mlflow() {
  echo "== mlflow"
  check "MLflow /health from host (localhost:30500)" curl -fsS http://localhost:30500/health
  local code
  code=$(kubectl -n cg-batch run cg-smoke-curl --rm -i --restart=Never --quiet --image "$CURL_IMAGE" -- \
         curl -s -o /dev/null -w '%{http_code}' http://cg-mlflow.cg-batch:5000/health 2>/dev/null | tail -c 3)
  [ "$code" = "200" ] && pass "MLflow via in-cluster DNS (allowed-hosts OK)" || fail "MLflow via in-cluster DNS (got $code)"
}

smoke_monitoring() {
  echo "== monitoring"
  check "Grafana /api/health (localhost:30300)" curl -fsS http://localhost:30300/api/health
  check "PodMonitor cg-components" kubectl -n cg-monitoring get podmonitor cg-components
  check "Loki ready" kubectl -n cg-monitoring rollout status deploy/cg-loki --timeout=10s
  check "Alloy ready (pod logs -> Loki)" kubectl -n cg-monitoring rollout status deploy/cg-alloy --timeout=10s
  check "Loki has cg-* logs" sh -c "kubectl get --raw \
    /api/v1/namespaces/cg-monitoring/services/cg-loki:3100/proxy/loki/api/v1/label/namespace/values | grep -q cg-"
  check "Postgres role grafana_ro (Airflow/MLflow datasources)" \
    kubectl -n cg-storage wait --for=condition=complete job/cg-grafana-reader --timeout=10s
  local dash
  dash=$(kubectl -n cg-monitoring get configmap -l grafana_dashboard=1,app.kubernetes.io/part-of=cryptoguard --no-headers 2>/dev/null | wc -l)
  [ "$dash" -ge 3 ] && pass "$dash CryptoGuard dashboards loaded" || fail "dashboards loaded: $dash"
  local prom down
  prom=$(kubectl -n cg-monitoring get pod -l app.kubernetes.io/name=prometheus -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
  down=$(kubectl -n cg-monitoring exec "$prom" -c prometheus -- \
         wget -qO- 'http://localhost:9090/api/v1/query?query=count(up%7Bnamespace%3D~%22cg-.*%22%7D%3D%3D0)' 2>/dev/null \
         | grep -oE '"value":\[[^]]*\]' | grep -oE '"[0-9]+"' | tr -d '"')
  [ -z "$down" ] && pass "no cg-* scrape target down" || fail "$down cg-* scrape target(s) down (Prometheus → Status → Targets)"
}

case "$PROFILE" in
  core) smoke_core ;;
  stream) smoke_stream ;;
  batch) smoke_batch ;;
  serving) smoke_serving ;;
  mlflow) smoke_mlflow ;;
  monitoring) smoke_monitoring ;;
  all) smoke_core; smoke_stream; smoke_batch; smoke_serving; smoke_monitoring ;;
  *) echo "unknown profile $PROFILE"; exit 2 ;;
esac
echo
if [ "$fails" -eq 0 ]; then echo "smoke[$PROFILE]: ALL PASS"; else echo "smoke[$PROFILE]: $fails FAIL"; exit 1; fi
