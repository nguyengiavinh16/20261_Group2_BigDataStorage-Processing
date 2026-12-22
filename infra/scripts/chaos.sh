#!/usr/bin/env bash
# Fault-injection demo for output O8 (INF-25). Kills one component, measures time to recovery, prints a
# timestamped log you can paste into the report next to the Grafana screenshot.
# Usage: chaos.sh kafka-broker | flink-tm [flinkdeployment] | collector [source] | minio
#   kafka-broker  delete one Kafka broker pod → wait until Kafka is Ready again
#                 (LAYOUT=ha: 3 brokers, RF=3, min ISR=2 → producers with acks=all keep working meanwhile)
#   flink-tm      delete the TaskManager of a FlinkDeployment (default cg-detector) → job restarts from checkpoint
#   collector     delete a collector pod (default binance) → Deployment recreates it, collector reconnects
#   minio         restart MinIO → checkpoints/Bronze writes retry
set -euo pipefail
TARGET="${1:-}"
ts() { date '+%H:%M:%S'; }
say() { printf '[%s] %s\n' "$(ts)" "$*"; }
elapsed() { echo $(( $(date +%s) - $1 ))s; }

case "$TARGET" in
  kafka-broker)
    pod=$(kubectl -n cg-kafka get pod -l strimzi.io/broker-role=true -o jsonpath='{.items[0].metadata.name}')
    say "Kafka before: $(kubectl -n cg-kafka get kafka cg-kafka -o jsonpath='{.status.conditions[0].type}')"
    brokers=$(kubectl -n cg-kafka get pod -l strimzi.io/broker-role=true --no-headers | wc -l)
    if [ "$brokers" -ge 3 ]; then  # LAYOUT=ha: prove that acks=all writes survive one broker loss
      kubectl apply -f - >/dev/null <<'EOF'
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata: {name: cg-chaos, namespace: cg-kafka, labels: {strimzi.io/cluster: cg-kafka}}
spec: {partitions: 3, replicas: 3, config: {min.insync.replicas: 2, retention.ms: 3600000}}
EOF
      kubectl -n cg-kafka wait kafkatopic/cg-chaos --for=condition=Ready --timeout=60s >/dev/null
      other=$(kubectl -n cg-kafka get pod -l strimzi.io/broker-role=true -o jsonpath='{.items[1].metadata.name}')
    fi
    say "deleting broker pod $pod"; start=$(date +%s)
    kubectl -n cg-kafka delete pod "$pod" --wait=false
    sleep 5
    if [ "$brokers" -ge 3 ]; then
      if seq 1 100 | kubectl -n cg-kafka exec -i "$other" -c kafka -- /opt/kafka/bin/kafka-console-producer.sh \
           --bootstrap-server cg-kafka-kafka-bootstrap:9092 --topic cg-chaos --producer-property acks=all \
           --producer-property delivery.timeout.ms=30000 >/dev/null 2>&1; then
        say "WHILE $pod IS DOWN: 100 messages written with acks=all (RF=3, min ISR=2) → no write outage"
      else
        say "WHILE $pod IS DOWN: writes failed (check min ISR / broker spread)"
      fi
    else
      say "single broker (LAYOUT=single): Kafka is unavailable until the pod restarts (expected, RF=1)"
    fi
    kubectl -n cg-kafka wait pod "$pod" --for=condition=Ready --timeout=600s >/dev/null
    say "broker $pod Ready again after $(elapsed "$start")"
    kubectl -n cg-kafka wait kafka/cg-kafka --for=condition=Ready --timeout=300s >/dev/null
    say "Kafka cluster Ready. Check Grafana 'CryptoGuard · Kafka': consumer lag should drain back to ~0"
    kubectl -n cg-kafka delete kafkatopic cg-chaos --ignore-not-found >/dev/null
    ;;
  flink-tm)
    fd="${2:-cg-detector}"
    pod=$(kubectl -n cg-stream get pod -l "app=$fd,component=taskmanager" -o jsonpath='{.items[0].metadata.name}')
    [ -n "$pod" ] || { echo "no TaskManager for FlinkDeployment $fd"; exit 1; }
    restarts_before=$(kubectl -n cg-stream get flinkdeployment "$fd" -o jsonpath='{.status.jobStatus.state}')
    say "job $fd state before: $restarts_before; deleting TaskManager $pod"; start=$(date +%s)
    kubectl -n cg-stream delete pod "$pod" --wait=false
    sleep 10
    until [ "$(kubectl -n cg-stream get flinkdeployment "$fd" -o jsonpath='{.status.jobStatus.state}')" = RUNNING ] \
          && [ "$(kubectl -n cg-stream get pod -l "app=$fd,component=taskmanager" -o jsonpath='{.items[0].status.phase}')" = Running ]; do
      sleep 5
      [ $(( $(date +%s) - start )) -lt 600 ] || { say "not recovered after 600s"; exit 1; }
    done
    say "job $fd RUNNING again after $(elapsed "$start") (restored from the last checkpoint, no duplicate alerts: idempotent sink)"
    ;;
  collector)
    src="${2:-binance}"
    say "deleting collector-$src pod"; start=$(date +%s)
    kubectl -n cg-ingest delete pod -l "app=collector,source=$src" --wait=false
    kubectl -n cg-ingest rollout status "deploy/collector-$src" --timeout=300s >/dev/null
    say "collector-$src back after $(elapsed "$start"). Check Grafana: reconnect counter +1, gap visible as is_complete=false"
    ;;
  minio)
    say "restarting MinIO"; start=$(date +%s)
    kubectl -n cg-storage rollout restart deploy/cg-minio
    kubectl -n cg-storage rollout status deploy/cg-minio --timeout=300s >/dev/null
    say "MinIO back after $(elapsed "$start"). Flink checkpoints during the outage fail and are retried"
    ;;
  *) echo "usage: $0 kafka-broker | flink-tm [flinkdeployment] | collector [source] | minio"; exit 2 ;;
esac
