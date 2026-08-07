#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

MTLS_NAMESPACE=${MTLS_NAMESPACE:-production-mtls}
GENERATION=${1:-}
COMPONENT=${2:-}
ROTATION_TIMEOUT_SECONDS=${ROTATION_TIMEOUT_SECONDS:-1200}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$MTLS_NAMESPACE"}
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

capture_statefulset_pod_uids() {
  local replicas
  local ordinal
  local pod_name
  local pod_uid

  replicas=$(kubectl -n "$MTLS_NAMESPACE" get statefulset "$COMPONENT" \
    -o jsonpath='{.spec.replicas}')
  [[ "$replicas" =~ ^[1-9][0-9]*$ ]] || \
    die "StatefulSet/$COMPONENT has an invalid replica count: $replicas"

  for ((ordinal = 0; ordinal < replicas; ordinal++)); do
    pod_name="$COMPONENT-$ordinal"
    pod_uid=$(kubectl -n "$MTLS_NAMESPACE" get pod "$pod_name" \
      -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
    [[ -n "$pod_uid" ]] || die "expected StatefulSet Pod not found: $pod_name"
    printf '%s=%s\n' "$pod_name" "$pod_uid"
  done
}

capture_pvc_mapping() {
  kubectl -n "$MTLS_NAMESPACE" get pvc -l "app=$COMPONENT" \
    -o jsonpath='{range .items[*]}{.metadata.name}={.metadata.uid}={.spec.volumeName}{"\n"}{end}' |
    sort
}

[[ -n "$GENERATION" && -n "$COMPONENT" ]] || \
  die "usage: $0 <generation-name> <kafka|kraftcontroller|connect|schemaregistry|controlcenter>"
[[ "$ROTATION_TIMEOUT_SECONDS" =~ ^[1-9][0-9]*$ ]] || \
  die "ROTATION_TIMEOUT_SECONDS must be a positive integer"

[[ -n "${EXPECTED_CONTEXT:-}" ]] || \
  die "EXPECTED_CONTEXT must be exported before rotating a component"
current_context=$(kubectl config current-context)
[[ "$current_context" == "$EXPECTED_CONTEXT" ]] || \
  die "kubectl context changed: expected $EXPECTED_CONTEXT, got $current_context"

case "$COMPONENT" in
  kafka)
    SECRET_NAME=tls-kafka
    SERVER_PORT=9071
    ;;
  kraftcontroller)
    SECRET_NAME=tls-kraftcontroller
    SERVER_PORT=9074
    ;;
  connect)
    SECRET_NAME=tls-connect
    SERVER_PORT=8083
    ;;
  schemaregistry)
    SECRET_NAME=tls-schemaregistry
    SERVER_PORT=8081
    ;;
  controlcenter)
    SECRET_NAME=tls-controlcenter
    SERVER_PORT=9021
    ;;
  *)
    die "unsupported component: $COMPONENT"
    ;;
esac

SERVER_HOST="$COMPONENT.$MTLS_NAMESPACE.svc.cluster.local"
EXPECTED_CERTIFICATE="$PKI_ROOT/releases/$GENERATION/$COMPONENT/fullchain.pem"

[[ -s "$EXPECTED_CERTIFICATE" ]] || \
  die "replacement certificate not found: $EXPECTED_CERTIFICATE"

MTLS_NAMESPACE="$MTLS_NAMESPACE" \
EXPECTED_CONTEXT="${EXPECTED_CONTEXT:-}" \
  "$SCRIPT_DIR/health-gate.sh"

old_secret_rv=$(kubectl -n "$MTLS_NAMESPACE" get secret "$SECRET_NAME" \
  -o jsonpath='{.metadata.resourceVersion}')
old_sts_generation=$(kubectl -n "$MTLS_NAMESPACE" get statefulset "$COMPONENT" \
  -o jsonpath='{.metadata.generation}')
old_update_revision=$(kubectl -n "$MTLS_NAMESPACE" get statefulset "$COMPONENT" \
  -o jsonpath='{.status.updateRevision}')
old_uids=$(capture_statefulset_pod_uids | sort)
old_pvcs=$(capture_pvc_mapping)

[[ -n "$old_uids" ]] || die "no existing $COMPONENT Pods found in $MTLS_NAMESPACE"

printf 'Before rotation:\n'
printf '  Secret %s resourceVersion=%s\n' "$SECRET_NAME" "$old_secret_rv"
printf '  StatefulSet generation=%s updateRevision=%s\n' \
  "$old_sts_generation" "$old_update_revision"
printf '%s\n' "$old_uids"
printf '  PVC mapping:\n%s\n' "${old_pvcs:-<none>}"

CONFIRM_ROTATION=yes \
MTLS_NAMESPACE="$MTLS_NAMESPACE" \
PKI_ROOT="$PKI_ROOT" \
  "$SCRIPT_DIR/publish-secret.sh" "$GENERATION" "$COMPONENT"

new_secret_rv=$(kubectl -n "$MTLS_NAMESPACE" get secret "$SECRET_NAME" \
  -o jsonpath='{.metadata.resourceVersion}')

[[ "$new_secret_rv" != "$old_secret_rv" ]] || \
  die "$SECRET_NAME resourceVersion did not change"

deadline=$((SECONDS + ROTATION_TIMEOUT_SECONDS))

if [[ "$COMPONENT" == "kafka" || "$COMPONENT" == "kraftcontroller" ]]; then
  expected_tracking="\"$SECRET_NAME\":\"$new_secret_rv\""
  tracking_seen=no

  while (( SECONDS < deadline )); do
    tracked_versions=$(kubectl -n "$MTLS_NAMESPACE" get "$COMPONENT" "$COMPONENT" \
      -o go-template='{{index .metadata.annotations "platform.confluent.io/tracked-secrets-versions"}}' \
      2>/dev/null || true)

    if [[ "$tracked_versions" == *"$expected_tracking"* ]]; then
      tracking_seen=yes
      break
    fi

    sleep 5
  done

  [[ "$tracking_seen" == "yes" ]] || \
    die "CFK did not record $SECRET_NAME resourceVersion $new_secret_rv before timeout"
fi

statefulset_changed=no
while (( SECONDS < deadline )); do
  new_sts_generation=$(kubectl -n "$MTLS_NAMESPACE" get statefulset "$COMPONENT" \
    -o jsonpath='{.metadata.generation}' 2>/dev/null || true)
  new_update_revision=$(kubectl -n "$MTLS_NAMESPACE" get statefulset "$COMPONENT" \
    -o jsonpath='{.status.updateRevision}' 2>/dev/null || true)

  if [[ -n "$new_sts_generation" ]] && \
     { [[ "$new_sts_generation" != "$old_sts_generation" ]] || \
       [[ "$new_update_revision" != "$old_update_revision" ]]; }; then
    statefulset_changed=yes
    break
  fi

  sleep 5
done

[[ "$statefulset_changed" == "yes" ]] || \
  die "StatefulSet template did not change before timeout"

remaining_seconds=$((deadline - SECONDS))
(( remaining_seconds > 0 )) || die "rotation timed out before rollout began"

kubectl -n "$MTLS_NAMESPACE" rollout status "statefulset/$COMPONENT" \
  --timeout="${remaining_seconds}s"

all_replaced=yes
while IFS='=' read -r pod_name old_uid; do
  [[ -n "$pod_name" && -n "$old_uid" ]] || continue

  current_uid=$(kubectl -n "$MTLS_NAMESPACE" get pod "$pod_name" \
    -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
  ready_status=$(kubectl -n "$MTLS_NAMESPACE" get pod "$pod_name" \
    -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)

  if [[ -z "$current_uid" || "$current_uid" == "$old_uid" || "$ready_status" != "True" ]]; then
    all_replaced=no
    printf 'ERROR: %s was not replaced and Ready as expected.\n' "$pod_name" >&2
  fi
done <<<"$old_uids"

[[ "$all_replaced" == "yes" ]] || \
  die "not every original Pod has a new UID and Ready=True"

kubectl -n "$MTLS_NAMESPACE" wait \
  --for=condition=Ready \
  pod/mtls-client \
  --timeout=5m >/dev/null

expected_serial=$(openssl x509 -in "$EXPECTED_CERTIFICATE" -noout -serial | tr -d '\r')
remaining_seconds=$((deadline - SECONDS))
(( remaining_seconds > 0 )) || die "rotation timed out before served-certificate verification"
handshake_timeout=30
(( remaining_seconds < handshake_timeout )) && handshake_timeout=$remaining_seconds

live_serial=$(kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- bash -o pipefail -ec '
  host=$1
  port=$2
  handshake_timeout=$3
  timeout "${handshake_timeout}s" openssl s_client \
    -connect "$host:$port" \
    -servername "$host" \
    -verify_hostname "$host" \
    -verify_return_error \
    -cert /mnt/client/fullchain.pem \
    -key /mnt/client/privkey.pem \
    -CAfile /mnt/client/cacerts.pem \
    </dev/null 2>/dev/null |
  openssl x509 -noout -serial
' sh "$SERVER_HOST" "$SERVER_PORT" "$handshake_timeout" | tr -d '\r')

[[ "$live_serial" == "$expected_serial" ]] || \
  die "served certificate serial does not match $GENERATION: expected $expected_serial, got $live_serial"

current_uids=$(capture_statefulset_pod_uids | sort)
current_pvcs=$(capture_pvc_mapping)

[[ "$current_pvcs" == "$old_pvcs" ]] || \
  die "PVC UID/PV mapping changed during $COMPONENT certificate rotation"

printf 'After rotation:\n'
printf '  Secret %s resourceVersion=%s\n' "$SECRET_NAME" "$new_secret_rv"
printf '  Served certificate %s\n' "$live_serial"
printf '%s\n' "$current_uids"
printf '  PVC mapping:\n%s\n' "${current_pvcs:-<none>}"
kubectl -n "$MTLS_NAMESPACE" get "$COMPONENT" "$COMPONENT"

MTLS_NAMESPACE="$MTLS_NAMESPACE" \
EXPECTED_CONTEXT="${EXPECTED_CONTEXT:-}" \
  "$SCRIPT_DIR/health-gate.sh"
