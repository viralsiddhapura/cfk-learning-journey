#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

MTLS_NAMESPACE=${MTLS_NAMESPACE:-production-mtls}
BOOTSTRAP_ENDPOINT=${BOOTSTRAP_ENDPOINT:-"kafka.$MTLS_NAMESPACE.svc.cluster.local:9071"}
CFK_OPERATOR_NAMESPACE=${CFK_OPERATOR_NAMESPACE:-cfk-system}
STABILITY_WINDOW_SECONDS=${STABILITY_WINDOW_SECONDS:-10}

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

[[ -n "${EXPECTED_CONTEXT:-}" ]] || \
  die "EXPECTED_CONTEXT must be exported before running the health gate"
[[ "$STABILITY_WINDOW_SECONDS" =~ ^[1-9][0-9]*$ ]] || \
  die "STABILITY_WINDOW_SECONDS must be a positive integer"
(( STABILITY_WINDOW_SECONDS <= 300 )) || \
  die "STABILITY_WINDOW_SECONDS must not exceed 300"

current_context=$(kubectl config current-context)
[[ "$current_context" == "$EXPECTED_CONTEXT" ]] || \
  die "kubectl context changed: expected $EXPECTED_CONTEXT, got $current_context"

capture_pod_stability() {
  local namespace=$1
  local selector=$2

  kubectl -n "$namespace" get pods -l "$selector" \
    -o jsonpath='{range .items[*]}{.metadata.name}={.metadata.uid}={.status.containerStatuses[0].restartCount}={.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' |
    sort
}

check_component() {
  local kind=$1
  local name=$2
  local expected_replicas=$3
  local phase
  local replicas
  local ready_replicas
  local ready_pods

  phase=$(kubectl -n "$MTLS_NAMESPACE" get "$kind" "$name" \
    -o jsonpath='{.status.phase}')
  replicas=$(kubectl -n "$MTLS_NAMESPACE" get "$kind" "$name" \
    -o jsonpath='{.status.replicas}')
  ready_replicas=$(kubectl -n "$MTLS_NAMESPACE" get "$kind" "$name" \
    -o jsonpath='{.status.readyReplicas}')
  ready_pods=$(kubectl -n "$MTLS_NAMESPACE" get pods -l "app=$name" \
    -o jsonpath='{range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' |
    grep -c '^True$' || true)

  [[ "$phase" == "RUNNING" ]] || die "$kind/$name phase is $phase, not RUNNING"
  [[ "$replicas" == "$expected_replicas" ]] || \
    die "$kind/$name reports $replicas replicas; expected $expected_replicas"
  [[ "$ready_replicas" == "$expected_replicas" ]] || \
    die "$kind/$name reports $ready_replicas Ready replicas; expected $expected_replicas"
  [[ "$ready_pods" == "$expected_replicas" ]] || \
    die "$name has $ready_pods Ready Pods; expected $expected_replicas"
}

check_component kraftcontroller kraftcontroller 3
check_component kafka kafka 3
check_component connect connect 1
check_component schemaregistry schemaregistry 1
check_component controlcenter controlcenter 1

operator_replicas=$(kubectl -n "$CFK_OPERATOR_NAMESPACE" get deployment confluent-operator \
  -o jsonpath='{.spec.replicas}')
operator_ready=$(kubectl -n "$CFK_OPERATOR_NAMESPACE" get deployment confluent-operator \
  -o jsonpath='{.status.readyReplicas}')
operator_available=$(kubectl -n "$CFK_OPERATOR_NAMESPACE" get deployment confluent-operator \
  -o jsonpath='{.status.availableReplicas}')
[[ -n "$operator_replicas" && "$operator_ready" == "$operator_replicas" && \
   "$operator_available" == "$operator_replicas" ]] || \
  die "CFK operator is not fully Ready/Available: desired=$operator_replicas ready=${operator_ready:-0} available=${operator_available:-0}"

component_snapshot_before=$(capture_pod_stability "$MTLS_NAMESPACE" 'confluent-platform=true')
operator_snapshot_before=$(capture_pod_stability "$CFK_OPERATOR_NAMESPACE" 'app=confluent-operator')
[[ -n "$component_snapshot_before" ]] || die "no Confluent component Pods found"
[[ -n "$operator_snapshot_before" ]] || die "no CFK operator Pods found"

kubectl -n "$MTLS_NAMESPACE" wait \
  --for=condition=Ready \
  pod/mtls-client \
  --timeout=2m >/dev/null

kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- \
  timeout 30s \
  kafka-topics \
  --bootstrap-server "$BOOTSTRAP_ENDPOINT" \
  --command-config /mnt/client/client.properties \
  --list >/dev/null

under_replicated=$(kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- \
  timeout 30s \
  kafka-topics \
  --bootstrap-server "$BOOTSTRAP_ENDPOINT" \
  --command-config /mnt/client/client.properties \
  --describe \
  --under-replicated-partitions)

[[ -z "$under_replicated" ]] || \
  die "Kafka has under-replicated partitions: $under_replicated"

unavailable=$(kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- \
  timeout 30s \
  kafka-topics \
  --bootstrap-server "$BOOTSTRAP_ENDPOINT" \
  --command-config /mnt/client/client.properties \
  --describe \
  --unavailable-partitions)

[[ -z "$unavailable" ]] || \
  die "Kafka has unavailable partitions: $unavailable"

kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- \
  timeout 30s \
  kafka-metadata-quorum \
  --bootstrap-server "$BOOTSTRAP_ENDPOINT" \
  --command-config /mnt/client/client.properties \
  describe --status >/dev/null

sleep "$STABILITY_WINDOW_SECONDS"

component_snapshot_after=$(capture_pod_stability "$MTLS_NAMESPACE" 'confluent-platform=true')
operator_snapshot_after=$(capture_pod_stability "$CFK_OPERATOR_NAMESPACE" 'app=confluent-operator')
[[ "$component_snapshot_after" == "$component_snapshot_before" ]] || \
  die "component Pod UID/readiness/restart counters changed during the stability window"
[[ "$operator_snapshot_after" == "$operator_snapshot_before" ]] || \
  die "CFK operator Pod UID/readiness/restart counters changed during the stability window"

printf 'PASS: CFK and all components stayed stable for %ss; Kafka has no URPs or unavailable partitions; KRaft quorum responds.\n' \
  "$STABILITY_WINDOW_SECONDS"
