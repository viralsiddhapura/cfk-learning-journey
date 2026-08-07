#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

MTLS_NAMESPACE=${MTLS_NAMESPACE:-production-mtls}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$MTLS_NAMESPACE"}
GENERATION=${1:-}
COMPONENT=${2:-}
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

[[ -n "$GENERATION" && -n "$COMPONENT" ]] || \
  die "usage: $0 <generation-name> <kafka|kraftcontroller|connect|schemaregistry|controlcenter|kafka-admin>"

case "$COMPONENT" in
  kafka) SECRET_NAME=tls-kafka ;;
  kraftcontroller) SECRET_NAME=tls-kraftcontroller ;;
  connect) SECRET_NAME=tls-connect ;;
  schemaregistry) SECRET_NAME=tls-schemaregistry ;;
  controlcenter) SECRET_NAME=tls-controlcenter ;;
  kafka-admin) SECRET_NAME=tls-kafka-admin ;;
  *) die "unsupported component: $COMPONENT" ;;
esac

[[ -n "${EXPECTED_CONTEXT:-}" ]] || \
  die "EXPECTED_CONTEXT must be exported before publishing a Secret"
current_context=$(kubectl config current-context)
[[ "$current_context" == "$EXPECTED_CONTEXT" ]] || \
  die "kubectl context changed: expected $EXPECTED_CONTEXT, got $current_context"

COMPONENT_DIR="$PKI_ROOT/releases/$GENERATION/$COMPONENT"

for file in fullchain.pem privkey.pem cacerts.pem; do
  [[ -s "$COMPONENT_DIR/$file" ]] || die "missing file: $COMPONENT_DIR/$file"
done

MTLS_NAMESPACE="$MTLS_NAMESPACE" \
PKI_ROOT="$PKI_ROOT" \
EXPECTED_LEAF_DAYS="${EXPECTED_LEAF_DAYS:-2}" \
MIN_FRESH_REMAINING_SECONDS="${MIN_PUBLISH_REMAINING_SECONDS:-21600}" \
ALLOW_STALE_CERTIFICATE="${ALLOW_STALE_CERTIFICATE:-no}" \
  "$SCRIPT_DIR/inspect-generation.sh" "$GENERATION" >/dev/null

kubectl get namespace "$MTLS_NAMESPACE" >/dev/null

local_fingerprint=$(openssl x509 \
  -in "$COMPONENT_DIR/fullchain.pem" \
  -noout -fingerprint -sha256)
local_ca_bundle_digest=$(openssl dgst -sha256 -binary \
  "$COMPONENT_DIR/cacerts.pem" |
  openssl base64 -A)
local_not_after=$(openssl x509 \
  -in "$COMPONENT_DIR/fullchain.pem" \
  -noout -enddate -dateopt iso_8601)

secret_exists=no
old_resource_version=
if kubectl -n "$MTLS_NAMESPACE" get secret "$SECRET_NAME" >/dev/null 2>&1; then
  secret_exists=yes
  [[ "${CONFIRM_ROTATION:-no}" == "yes" ]] || \
    die "$SECRET_NAME already exists; set CONFIRM_ROTATION=yes only after validating the replacement"

  old_resource_version=$(kubectl -n "$MTLS_NAMESPACE" get secret "$SECRET_NAME" \
    -o jsonpath='{.metadata.resourceVersion}')
  current_fingerprint=$(kubectl -n "$MTLS_NAMESPACE" get secret "$SECRET_NAME" \
    -o jsonpath='{.data.fullchain\.pem}' |
    openssl base64 -d -A |
    openssl x509 -noout -fingerprint -sha256)
  current_ca_bundle_digest=$(kubectl -n "$MTLS_NAMESPACE" get secret "$SECRET_NAME" \
    -o jsonpath='{.data.cacerts\.pem}' |
    openssl base64 -d -A |
    openssl dgst -sha256 -binary |
    openssl base64 -A)
  current_not_after=$(kubectl -n "$MTLS_NAMESPACE" get secret "$SECRET_NAME" \
    -o jsonpath='{.data.fullchain\.pem}' |
    openssl base64 -d -A |
    openssl x509 -noout -enddate -dateopt iso_8601)

  [[ "$current_fingerprint" != "$local_fingerprint" ]] || \
    die "$SECRET_NAME already contains the same certificate fingerprint"
  [[ "$current_ca_bundle_digest" == "$local_ca_bundle_digest" ]] || \
    die "$SECRET_NAME uses a different CA bundle; this leaf-rotation script intentionally blocks CA rotation"

  if [[ ! "$local_not_after" > "$current_not_after" ]] && \
     [[ "${ALLOW_ROLLBACK:-no}" != "yes" ]]; then
    die "replacement expiry ($local_not_after) is not later than the deployed expiry ($current_not_after); set ALLOW_ROLLBACK=yes only for an intentional, still-valid rollback"
  fi
fi

if [[ "$COMPONENT" == "kafka-admin" ]]; then
  for file in keystore.p12 truststore.p12 client.properties trust-only.properties; do
    [[ -s "$COMPONENT_DIR/$file" ]] || die "missing file: $COMPONENT_DIR/$file"
  done

  kubectl -n "$MTLS_NAMESPACE" create secret generic "$SECRET_NAME" \
    --from-file=fullchain.pem="$COMPONENT_DIR/fullchain.pem" \
    --from-file=privkey.pem="$COMPONENT_DIR/privkey.pem" \
    --from-file=cacerts.pem="$COMPONENT_DIR/cacerts.pem" \
    --from-file=keystore.p12="$COMPONENT_DIR/keystore.p12" \
    --from-file=truststore.p12="$COMPONENT_DIR/truststore.p12" \
    --from-file=client.properties="$COMPONENT_DIR/client.properties" \
    --from-file=trust-only.properties="$COMPONENT_DIR/trust-only.properties" \
    --dry-run=client \
    -o yaml |
    kubectl apply \
      --server-side \
      --field-manager=cfk-mtls-pki \
      -f -
else
  kubectl -n "$MTLS_NAMESPACE" create secret generic "$SECRET_NAME" \
    --from-file=fullchain.pem="$COMPONENT_DIR/fullchain.pem" \
    --from-file=privkey.pem="$COMPONENT_DIR/privkey.pem" \
    --from-file=cacerts.pem="$COMPONENT_DIR/cacerts.pem" \
    --dry-run=client \
    -o yaml |
    kubectl apply \
      --server-side \
      --field-manager=cfk-mtls-pki \
      -f -
fi

new_resource_version=$(kubectl -n "$MTLS_NAMESPACE" get secret "$SECRET_NAME" \
  -o jsonpath='{.metadata.resourceVersion}')
published_fingerprint=$(kubectl -n "$MTLS_NAMESPACE" get secret "$SECRET_NAME" \
  -o jsonpath='{.data.fullchain\.pem}' |
  openssl base64 -d -A |
  openssl x509 -noout -fingerprint -sha256)
published_ca_bundle_digest=$(kubectl -n "$MTLS_NAMESPACE" get secret "$SECRET_NAME" \
  -o jsonpath='{.data.cacerts\.pem}' |
  openssl base64 -d -A |
  openssl dgst -sha256 -binary |
  openssl base64 -A)

[[ "$published_fingerprint" == "$local_fingerprint" ]] || \
  die "published $SECRET_NAME fingerprint does not match the local generation"
[[ "$published_ca_bundle_digest" == "$local_ca_bundle_digest" ]] || \
  die "published $SECRET_NAME CA bundle does not match the local generation"

if [[ "$secret_exists" == "yes" && "$new_resource_version" == "$old_resource_version" ]]; then
  die "$SECRET_NAME resourceVersion did not change"
fi

kubectl -n "$MTLS_NAMESPACE" get secret "$SECRET_NAME" \
  -o custom-columns='NAME:.metadata.name,RESOURCE_VERSION:.metadata.resourceVersion,CREATED:.metadata.creationTimestamp'
