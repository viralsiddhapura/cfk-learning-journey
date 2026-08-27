#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd -- "$SCRIPT_DIR/../../../.." && pwd)

LAB_NS=${LAB_NS:-oauth-mtls-lab}
EXISTING_NS=${EXISTING_NS:-production-mtls}
KAFKA_NAME=${KAFKA_NAME:-kafka}
CFK_NS=${CFK_NS:-cfk-system}
CFK_RELEASE=${CFK_RELEASE:-confluent-operator}
CP_IMAGE=${CP_IMAGE:-docker.io/confluentinc/cp-server:7.9.8}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$LAB_NS"}
EXPECTED_CONTEXT=${EXPECTED_CONTEXT:-}

BASE_MANIFEST=${BASE_MANIFEST:-"$REPO_ROOT/production-mtls/03-components/kafka.yaml"}
VARIANT_MANIFEST=${VARIANT_MANIFEST:-"$REPO_ROOT/oauth-mtls/approach-b/03-components/kafka.yaml"}
HEALTH_GATE=${HEALTH_GATE:-"$REPO_ROOT/production-mtls/02-security/scripts/health-gate.sh"}
STATE_DIR=${STATE_DIR:-"$PKI_ROOT/approach-b"}
PREFLIGHT_RECORD=${PREFLIGHT_RECORD:-"$STATE_DIR/preflight.tsv"}

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

for command_name in kubectl helm jq openssl shasum
do
  command -v "$command_name" >/dev/null 2>&1 || \
    die "required command is unavailable: $command_name"
done

[[ "$LAB_NS" == oauth-mtls-lab ]] || \
  die "LAB_NS must be oauth-mtls-lab for the committed manifests"
[[ "$EXISTING_NS" == production-mtls ]] || \
  die "EXISTING_NS must be production-mtls for the committed full Kafka variant"
[[ "$KAFKA_NAME" == kafka ]] || die "KAFKA_NAME must be kafka"
[[ -n "$EXPECTED_CONTEXT" ]] || die "export EXPECTED_CONTEXT first"
[[ -s "$PKI_ROOT/kube-context.id" ]] || \
  die "missing context pin: $PKI_ROOT/kube-context.id"
[[ -f "$BASE_MANIFEST" ]] || die "base manifest not found: $BASE_MANIFEST"
[[ -f "$VARIANT_MANIFEST" ]] || die "variant manifest not found: $VARIANT_MANIFEST"
[[ -x "$HEALTH_GATE" ]] || die "health gate is not executable: $HEALTH_GATE"
[[ -s "$PKI_ROOT/idp-truststore.jks" ]] || \
  die "shared composite truststore is missing: $PKI_ROOT/idp-truststore.jks"
[[ -s "$PKI_ROOT/ca/ca.pem" ]] || die "shared CA certificate is missing"

current_context=$(kubectl config current-context)
saved_context=$(<"$PKI_ROOT/kube-context.id")
[[ "$current_context" == "$EXPECTED_CONTEXT" ]] || \
  die "current context is $current_context, expected $EXPECTED_CONTEXT"
[[ "$current_context" == "$saved_context" ]] || \
  die "current context differs from the saved context pin"

kubectl get namespace "$LAB_NS" >/dev/null
kubectl get namespace "$EXISTING_NS" >/dev/null

kubectl -n "$LAB_NS" wait \
  --for=condition=Ready pod \
  -l app=keycloak \
  --timeout=10m >/dev/null

keycloak_ready_endpoints=$(kubectl -n "$LAB_NS" get endpoints keycloak \
  -o json | jq '[.subsets[]?.addresses[]?] | length')
(( keycloak_ready_endpoints > 0 )) || die "Keycloak Service has no Ready endpoint"

installed_namespaces=$(helm get values "$CFK_RELEASE" -n "$CFK_NS" -o json |
  jq -c '.namespaceList // []')
printf '%s' "$installed_namespaces" |
  jq -e --arg namespace "$EXISTING_NS" \
    'index($namespace) != null' >/dev/null || \
  die "$EXISTING_NS is not in the CFK Helm namespaceList"

kubectl -n "$CFK_NS" get deployment confluent-operator -o json |
  jq -e --arg namespace "$EXISTING_NS" '
    [.spec.template.spec.containers[].args[]?] |
    any(contains($namespace))
  ' >/dev/null || die "the live CFK operator does not watch $EXISTING_NS"

base_json=$(kubectl create --dry-run=client --validate=false \
  -f "$BASE_MANIFEST" -o json)
variant_json=$(kubectl create --dry-run=client --validate=false \
  -f "$VARIANT_MANIFEST" -o json)

printf '%s' "$base_json" | jq -e '
  .metadata.name == "kafka" and
  .metadata.namespace == "production-mtls" and
  ((.spec.listeners.custom // []) | length == 0) and
  ((.spec.mountedVolumes.volumes // []) | length == 0) and
  ((.spec.mountedVolumes.volumeMounts // []) | length == 0) and
  ((.spec.configOverrides.jvm // []) | length == 0)
' >/dev/null || die "the original base now owns a field reserved for this overlay; rebase manually"

base_without_overlay=$(printf '%s' "$base_json" | jq -S -c '
  del(.spec.listeners.custom) |
  del(.spec.mountedVolumes) |
  del(.spec.configOverrides.jvm)
')
variant_without_overlay=$(printf '%s' "$variant_json" | jq -S -c '
  del(.spec.listeners.custom) |
  del(.spec.mountedVolumes) |
  del(.spec.configOverrides.jvm)
')
[[ "$base_without_overlay" == "$variant_without_overlay" ]] || \
  die "the full variant drifted from the production base outside approved OAuth fields"

expected_issuer="https://keycloak.$LAB_NS.svc.cluster.local:8443/realms/cfk-oauth"
expected_jwks="$expected_issuer/protocol/openid-connect/certs"

printf '%s' "$variant_json" | jq -e \
  --arg issuer "$expected_issuer" \
  --arg jwks "$expected_jwks" '
  .metadata.name == "kafka" and
  .metadata.namespace == "production-mtls" and
  (.spec.listeners.custom | length) == 1 and
  .spec.listeners.custom[0].name == "oauth" and
  .spec.listeners.custom[0].port == 9094 and
  .spec.listeners.custom[0].authentication.type == "oauth" and
  .spec.listeners.custom[0].authentication.oauthSettings.audience == "kafka" and
  .spec.listeners.custom[0].authentication.oauthSettings.expectedIssuer == $issuer and
  .spec.listeners.custom[0].authentication.oauthSettings.jwksEndpointUri == $jwks and
  .spec.listeners.custom[0].authentication.oauthSettings.subClaimName == "azp" and
  .spec.listeners.custom[0].tls.enabled == true and
  .spec.listeners.custom[0].tls.secretRef == "tls-kafka-oauth" and
  (.spec.mountedVolumes.volumes | length) == 1 and
  .spec.mountedVolumes.volumes[0].name == "idp-jvm-truststore" and
  .spec.mountedVolumes.volumes[0].secret.secretName == "idp-jvm-truststore" and
  (.spec.mountedVolumes.volumeMounts | length) == 1 and
  .spec.mountedVolumes.volumeMounts[0].mountPath == "/mnt/idp-trust" and
  (.spec.configOverrides.jvm | length) == 4 and
  any(.spec.configOverrides.jvm[]; contains("/mnt/idp-trust/truststore.jks")) and
  any(.spec.configOverrides.jvm[]; contains("oauthbearer.allowed.urls=" + $jwks))
' >/dev/null || die "the committed OAuth additions are incomplete or unexpected"

set +e
kubectl diff -f "$BASE_MANIFEST" >/dev/null
base_diff_rc=$?
set -e
(( base_diff_rc == 0 )) || \
  die "live Kafka no longer matches the original source manifest (kubectl diff exit $base_diff_rc)"

kafka_json=$(kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -o json)
kafka_uid=$(printf '%s' "$kafka_json" | jq -r '.metadata.uid')
kafka_generation=$(printf '%s' "$kafka_json" | jq -r '.metadata.generation')
live_image=$(printf '%s' "$kafka_json" | jq -r '.spec.image.application // empty')
live_spec_hash=$(printf '%s' "$kafka_json" | jq -S -c '.spec' |
  shasum -a 256 | awk '{print $1}')

[[ "$live_image" == "$CP_IMAGE" ]] || \
  die "live Kafka image $live_image differs from truststore source $CP_IMAGE"

printf '%s' "$kafka_json" | jq -e '
  .spec.tls.secretRef != null and
  .spec.listeners.internal.authentication.type == "mtls" and
  .spec.listeners.internal.authentication.mtls.sslClientAuthentication == "required" and
  .spec.listeners.replication.authentication.type == "mtls" and
  .spec.listeners.replication.authentication.mtls.sslClientAuthentication == "required" and
  .spec.dependencies.kRaftController.controllerListener.authentication.type == "mtls" and
  ((.spec.listeners.custom // []) |
    all(.name != "oauth" and .port != 9094)) and
  ((.spec.authorization // {}) | length == 0) and
  ([.spec.configOverrides.server[]? |
    select(test("authorizer|super[.]users"; "i"))] | length == 0) and
  ([.spec.configOverrides.jvm[]? |
    select(test("javax[.]net[.]ssl[.]trustStore|oauthbearer[.]allowed[.]urls"))] | length == 0)
' >/dev/null || die "live Kafka does not satisfy the mandatory baseline assertions"

kraft_name=$(printf '%s' "$kafka_json" |
  jq -r '.spec.dependencies.kRaftController.clusterRef.name // empty')
kraft_namespace=$(printf '%s' "$kafka_json" |
  jq -r --arg fallback "$EXISTING_NS" \
    '.spec.dependencies.kRaftController.clusterRef.namespace // $fallback')
[[ -n "$kraft_name" ]] || die "Kafka has no KRaft clusterRef"

kubectl -n "$kraft_namespace" get kraftcontroller "$kraft_name" -o json |
  jq -e '
    .spec.listeners.controller.authentication.type == "mtls" and
    .spec.listeners.controller.authentication.mtls.sslClientAuthentication == "required"
  ' >/dev/null || die "KRaft controller listener is not mandatory mTLS"

kubectl -n "$EXISTING_NS" get service kafka -o json |
  jq -e '.spec.ports | all(.port != 9094)' >/dev/null || \
  die "Service port 9094 is already allocated"

for resource in \
  secret/tls-kafka-oauth \
  secret/idp-jvm-truststore \
  networkpolicy/allow-oauth-lab-to-kafka
do
  if kubectl -n "$EXISTING_NS" get "$resource" >/dev/null 2>&1
  then
    die "$EXISTING_NS/$resource already exists; identify its owner"
  fi
done

EXPECTED_CONTEXT="$EXPECTED_CONTEXT" \
MTLS_NAMESPACE="$EXISTING_NS" \
CFK_OPERATOR_NAMESPACE="$CFK_NS" \
  "$HEALTH_GATE"

install -d -m 700 "$STATE_DIR"

kubectl -n "$EXISTING_NS" get pvc -l type=kafka -o json |
  jq -r '.items | sort_by(.metadata.name)[] |
    [.metadata.name, .metadata.uid, .spec.volumeName, .status.phase] | @tsv' \
  > "$STATE_DIR/pvcs.before.tsv"

kubectl -n "$EXISTING_NS" get pods -l app=kafka -o json |
  jq -r '.items | sort_by(.metadata.name)[] |
    [.metadata.name, .metadata.uid,
     .metadata.labels["controller-revision-hash"],
     ([.status.conditions[]? | select(.type == "Ready") | .status][0] // "False")] | @tsv' \
  > "$STATE_DIR/pods.before.tsv"

base_hash=$(shasum -a 256 "$BASE_MANIFEST" | awk '{print $1}')
variant_hash=$(shasum -a 256 "$VARIANT_MANIFEST" | awk '{print $1}')
timestamp=$(date -u '+%Y-%m-%dT%H:%M:%SZ')

printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
  "$current_context" "$EXISTING_NS" "$kafka_uid" "$kafka_generation" \
  "$live_image" "$live_spec_hash" "$base_hash" "$variant_hash" "$timestamp" \
  > "$PREFLIGHT_RECORD"
chmod 600 "$PREFLIGHT_RECORD" "$STATE_DIR/pvcs.before.tsv" \
  "$STATE_DIR/pods.before.tsv"

printf 'PASS: Approach B preflight recorded at %s\n' "$PREFLIGHT_RECORD"
printf 'Kafka UID=%s generation=%s specHash=%s\n' \
  "$kafka_uid" "$kafka_generation" "$live_spec_hash"
