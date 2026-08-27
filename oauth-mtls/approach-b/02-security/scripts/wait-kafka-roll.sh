#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd -- "$SCRIPT_DIR/../../../.." && pwd)

LAB_NS=${LAB_NS:-oauth-mtls-lab}
EXISTING_NS=${EXISTING_NS:-production-mtls}
KAFKA_NAME=${KAFKA_NAME:-kafka}
CFK_NS=${CFK_NS:-cfk-system}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$LAB_NS"}
EXPECTED_CONTEXT=${EXPECTED_CONTEXT:-}
ROLL_TIMEOUT_SECONDS=${ROLL_TIMEOUT_SECONDS:-1800}
STATE_DIR=${STATE_DIR:-"$PKI_ROOT/approach-b"}
HEALTH_GATE=${HEALTH_GATE:-"$REPO_ROOT/production-mtls/02-security/scripts/health-gate.sh"}

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

mode=${1:-enable}
[[ "$mode" == enable || "$mode" == rollback ]] || \
  die "usage: $0 [enable|rollback]"
[[ "$LAB_NS" == oauth-mtls-lab ]] || die "LAB_NS must be oauth-mtls-lab"
[[ "$EXISTING_NS" == production-mtls ]] || \
  die "EXISTING_NS must be production-mtls"
[[ -n "$EXPECTED_CONTEXT" ]] || die "export EXPECTED_CONTEXT first"
[[ "$ROLL_TIMEOUT_SECONDS" =~ ^[1-9][0-9]*$ ]] || \
  die "ROLL_TIMEOUT_SECONDS must be positive"
(( ROLL_TIMEOUT_SECONDS <= 3600 )) || \
  die "ROLL_TIMEOUT_SECONDS must not exceed 3600"
[[ -x "$HEALTH_GATE" ]] || die "health gate is unavailable: $HEALTH_GATE"
[[ -s "$STATE_DIR/pvcs.before.tsv" ]] || die "preflight PVC snapshot is missing"

if [[ "$mode" == enable ]]
then
  POD_BASELINE=${POD_BASELINE:-"$STATE_DIR/pods.before.tsv"}
else
  POD_BASELINE=${POD_BASELINE:-"$STATE_DIR/pods.before-rollback.tsv"}
fi
[[ -s "$POD_BASELINE" ]] || die "Pod baseline is missing: $POD_BASELINE"

current_context=$(kubectl config current-context)
[[ "$current_context" == "$EXPECTED_CONTEXT" ]] || \
  die "current context is $current_context, expected $EXPECTED_CONTEXT"
[[ "$current_context" == "$(<"$PKI_ROOT/kube-context.id")" ]] || \
  die "current context differs from the saved context pin"

deadline=$((SECONDS + ROLL_TIMEOUT_SECONDS))
complete=no

while (( SECONDS < deadline ))
do
  state=$(kubectl -n "$EXISTING_NS" get statefulset "$KAFKA_NAME" -o json)
  replicas=$(printf '%s' "$state" | jq -r '.spec.replicas // 0')
  ready=$(printf '%s' "$state" | jq -r '.status.readyReplicas // 0')
  updated=$(printf '%s' "$state" | jq -r '.status.updatedReplicas // 0')
  available=$(printf '%s' "$state" | jq -r '.status.availableReplicas // 0')
  partition=$(printf '%s' "$state" | jq -r \
    '.spec.updateStrategy.rollingUpdate.partition // 0')
  current_revision=$(printf '%s' "$state" |
    jq -r '.status.currentRevision // empty')
  target_revision=$(printf '%s' "$state" |
    jq -r '.status.updateRevision // empty')

  printf 'replicas=%s ready=%s updated=%s available=%s partition=%s current=%s target=%s\n' \
    "$replicas" "$ready" "$updated" "$available" "$partition" \
    "$current_revision" "$target_revision"

  if [[ "$replicas" -gt 0 && \
        "$ready" == "$replicas" && \
        "$updated" == "$replicas" && \
        "$available" == "$replicas" && \
        "$partition" == 0 && \
        -n "$current_revision" && \
        "$current_revision" == "$target_revision" ]]
  then
    complete=yes
    break
  fi

  sleep 10
done

[[ "$complete" == yes ]] || die "Kafka roll did not finish before the timeout"
kubectl -n "$EXISTING_NS" wait \
  --for=condition=Ready pod \
  -l app=kafka \
  --timeout=10m >/dev/null

kafka_json=$(kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -o json)
phase=$(printf '%s' "$kafka_json" | jq -r '.status.phase // empty')
ready_replicas=$(printf '%s' "$kafka_json" | jq -r '.status.readyReplicas // 0')
[[ "$phase" == RUNNING ]] || die "Kafka phase is $phase, not RUNNING"
[[ "$ready_replicas" == "$replicas" ]] || \
  die "Kafka reports $ready_replicas Ready replicas; expected $replicas"

if [[ "$mode" == enable ]]
then
  printf '%s' "$kafka_json" | jq -e '
    (.spec.listeners.custom // []) |
    any(.name == "oauth" and .port == 9094 and
        .authentication.type == "oauth" and
        .tls.enabled == true and
        .tls.secretRef == "tls-kafka-oauth")
  ' >/dev/null || die "the live Kafka CR does not contain the OAuth listener"

  kubectl -n "$EXISTING_NS" get service kafka -o json |
    jq -e '.spec.ports | any(.port == 9094)' >/dev/null || \
    die "Kafka Service does not expose port 9094"
else
  printf '%s' "$kafka_json" | jq -e '
    ((.spec.listeners.custom // []) | all(.name != "oauth" and .port != 9094)) and
    ([.spec.mountedVolumes.volumes[]? |
      select(.name == "idp-jvm-truststore")] | length == 0) and
    ([.spec.mountedVolumes.volumeMounts[]? |
      select(.name == "idp-jvm-truststore" or .mountPath == "/mnt/idp-trust")] | length == 0) and
    ([.spec.configOverrides.jvm[]? |
      select(contains("/mnt/idp-trust") or
             contains("oauthbearer.allowed.urls="))] | length == 0)
  ' >/dev/null || die "the live Kafka CR still references the OAuth overlay"

  kubectl -n "$EXISTING_NS" get service kafka -o json |
    jq -e '.spec.ports | all(.port != 9094)' >/dev/null || \
    die "Kafka Service still exposes port 9094"
fi

kubectl -n "$EXISTING_NS" get pvc -l type=kafka -o json |
  jq -r '.items | sort_by(.metadata.name)[] |
    [.metadata.name, .metadata.uid, .spec.volumeName, .status.phase] | @tsv' \
  > "$STATE_DIR/pvcs.after-$mode.tsv"

diff -u "$STATE_DIR/pvcs.before.tsv" "$STATE_DIR/pvcs.after-$mode.tsv" || \
  die "Kafka PVC identity or binding changed during the $mode roll"

current_pods="$STATE_DIR/pods.after-$mode.tsv"
kubectl -n "$EXISTING_NS" get pods -l app=kafka -o json |
  jq -r '.items | sort_by(.metadata.name)[] |
    [.metadata.name, .metadata.uid,
     .metadata.labels["controller-revision-hash"],
     ([.status.conditions[]? | select(.type == "Ready") | .status][0] // "False")] | @tsv' \
  > "$current_pods"

while IFS=$'\t' read -r pod_name old_uid old_revision old_ready
do
  new_line=$(awk -F '\t' -v pod="$pod_name" '$1 == pod {print; exit}' "$current_pods")
  [[ -n "$new_line" ]] || die "Pod $pod_name is missing after the $mode roll"
  IFS=$'\t' read -r new_name new_uid new_revision new_ready <<< "$new_line"
  [[ "$new_uid" != "$old_uid" ]] || \
    die "Pod $pod_name was not replaced during the $mode roll"
  [[ "$new_ready" == True ]] || die "Pod $pod_name is not Ready"
done < "$POD_BASELINE"

EXPECTED_CONTEXT="$EXPECTED_CONTEXT" \
MTLS_NAMESPACE="$EXISTING_NS" \
CFK_OPERATOR_NAMESPACE="$CFK_NS" \
  "$HEALTH_GATE"

printf 'PASS: Kafka completed the %s roll; all Pods were replaced, PVCs stayed unchanged, and the health gate passed.\n' \
  "$mode"
