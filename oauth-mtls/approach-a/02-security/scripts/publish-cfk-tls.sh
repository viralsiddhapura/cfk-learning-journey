#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'
umask 077

LAB_NS=${LAB_NS:-oauth-mtls-lab}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$LAB_NS"}
GENERATION=${1:-}
CONTEXT_FILE="$PKI_ROOT/kube-context.id"
MIN_REMAINING_SECONDS=${MIN_REMAINING_SECONDS:-3600}

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

note() {
  printf 'CHECK: %s\n' "$*"
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

require_command kubectl
require_command openssl

[[ "$LAB_NS" == "oauth-mtls-lab" ]] || \
  die "LAB_NS must be oauth-mtls-lab, got: $LAB_NS"
[[ -n "$GENERATION" ]] || die "usage: $0 <generation-name>"
[[ "$GENERATION" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || \
  die "generation name contains unsupported characters"
[[ "$MIN_REMAINING_SECONDS" =~ ^[0-9]+$ ]] || \
  die "MIN_REMAINING_SECONDS must be a non-negative integer"
[[ -s "$CONTEXT_FILE" ]] || \
  die "context pin is missing or empty: $CONTEXT_FILE"

EXPECTED_CONTEXT=$(<"$CONTEXT_FILE")
CURRENT_CONTEXT=$(kubectl config current-context) || \
  die "unable to read the current Kubernetes context"
note "saved context=$EXPECTED_CONTEXT"
note "current context=$CURRENT_CONTEXT"
[[ "$CURRENT_CONTEXT" == "$EXPECTED_CONTEXT" ]] || \
  die "kubectl context changed; no Secret was published"

kubectl get namespace "$LAB_NS" >/dev/null || \
  die "namespace $LAB_NS does not exist"

RELEASE_DIR="$PKI_ROOT/releases/$GENERATION"
[[ -d "$RELEASE_DIR" ]] || die "generation not found: $RELEASE_DIR"

for COMPONENT in kraftcontroller kafka; do
  COMPONENT_DIR="$RELEASE_DIR/$COMPONENT"
  CERTIFICATE="$COMPONENT_DIR/fullchain.pem"
  PRIVATE_KEY="$COMPONENT_DIR/privkey.pem"
  CA_BUNDLE="$COMPONENT_DIR/cacerts.pem"
  SECRET_NAME="tls-$COMPONENT"

  for FILE_PATH in "$CERTIFICATE" "$PRIVATE_KEY" "$CA_BUNDLE"; do
    [[ -s "$FILE_PATH" ]] || die "missing or empty file: $FILE_PATH"
  done

  openssl verify -CAfile "$CA_BUNDLE" -purpose sslserver \
    "$CERTIFICATE" >/dev/null || \
    die "$COMPONENT certificate is not valid for TLS server authentication"
  openssl verify -CAfile "$CA_BUNDLE" -purpose sslclient \
    "$CERTIFICATE" >/dev/null || \
    die "$COMPONENT certificate is not valid for TLS client authentication"
  openssl x509 -in "$CERTIFICATE" -checkend "$MIN_REMAINING_SECONDS" \
    -noout >/dev/null || \
    die "$COMPONENT certificate expires in less than $MIN_REMAINING_SECONDS seconds"

  openssl x509 -in "$CERTIFICATE" \
    -checkhost "$COMPONENT.$LAB_NS.svc.cluster.local" -noout >/dev/null || \
    die "$COMPONENT certificate lacks the service FQDN SAN"
  openssl x509 -in "$CERTIFICATE" \
    -checkhost "$COMPONENT-0.$COMPONENT.$LAB_NS.svc.cluster.local" \
    -noout >/dev/null || \
    die "$COMPONENT certificate lacks the ordinal/headless-service SAN"

  CERTIFICATE_KEY_HASH=$(openssl x509 -in "$CERTIFICATE" -pubkey -noout |
    openssl pkey -pubin -outform DER 2>/dev/null |
    openssl dgst -sha256)
  PRIVATE_KEY_HASH=$(openssl pkey -in "$PRIVATE_KEY" -pubout \
    -outform DER 2>/dev/null |
    openssl dgst -sha256)
  [[ "$CERTIFICATE_KEY_HASH" == "$PRIVATE_KEY_HASH" ]] || \
    die "$COMPONENT certificate and private key do not match"

  LOCAL_FINGERPRINT=$(openssl x509 -in "$CERTIFICATE" \
    -noout -fingerprint -sha256)
  LOCAL_CA_DIGEST=$(openssl dgst -sha256 -binary "$CA_BUNDLE" |
    openssl base64 -A)
  note "$COMPONENT $LOCAL_FINGERPRINT"

  if kubectl -n "$LAB_NS" get secret "$SECRET_NAME" >/dev/null 2>&1; then
    CURRENT_FINGERPRINT=$(kubectl -n "$LAB_NS" get secret "$SECRET_NAME" \
      -o jsonpath='{.data.fullchain\.pem}' |
      openssl base64 -d -A |
      openssl x509 -noout -fingerprint -sha256)
    CURRENT_CA_DIGEST=$(kubectl -n "$LAB_NS" get secret "$SECRET_NAME" \
      -o jsonpath='{.data.cacerts\.pem}' |
      openssl base64 -d -A |
      openssl dgst -sha256 -binary |
      openssl base64 -A)

    [[ "$CURRENT_CA_DIGEST" == "$LOCAL_CA_DIGEST" ]] || \
      die "$SECRET_NAME uses another CA bundle; this leaf-publish wrapper deliberately blocks CA rotation"

    [[ "$CURRENT_FINGERPRINT" == "$LOCAL_FINGERPRINT" ]] || \
      die "$SECRET_NAME contains a different certificate; this initial-publish wrapper deliberately blocks live rotation"

    note "$SECRET_NAME currently has $CURRENT_FINGERPRINT"
  fi

  kubectl -n "$LAB_NS" create secret generic "$SECRET_NAME" \
    --from-file=fullchain.pem="$CERTIFICATE" \
    --from-file=privkey.pem="$PRIVATE_KEY" \
    --from-file=cacerts.pem="$CA_BUNDLE" \
    --dry-run=client \
    -o yaml |
    kubectl apply --server-side \
      --field-manager=oauth-mtls-approach-a-pki \
      -f - >/dev/null || die "failed to publish $SECRET_NAME"

  PUBLISHED_FINGERPRINT=$(kubectl -n "$LAB_NS" get secret "$SECRET_NAME" \
    -o jsonpath='{.data.fullchain\.pem}' |
    openssl base64 -d -A |
    openssl x509 -noout -fingerprint -sha256)
  [[ "$PUBLISHED_FINGERPRINT" == "$LOCAL_FINGERPRINT" ]] || \
    die "published $SECRET_NAME fingerprint does not match the selected generation"

  kubectl -n "$LAB_NS" get secret "$SECRET_NAME" \
    -o custom-columns='NAME:.metadata.name,RESOURCE_VERSION:.metadata.resourceVersion,CREATED:.metadata.creationTimestamp'
done

printf 'RESULT: Kafka and KRaft TLS Secrets match generation %s.\n' "$GENERATION"
