#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'
umask 077

LAB_NS=${LAB_NS:-oauth-mtls-lab}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$LAB_NS"}
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
REPO_ROOT=$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel)
KEYCLOAK_PKI="$PKI_ROOT/keycloak"
CREDENTIAL_DIR="$PKI_ROOT/credentials"

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

[[ "$LAB_NS" == oauth-mtls-lab ]] || die "LAB_NS must be oauth-mtls-lab"
mkdir -p "$PKI_ROOT"
PKI_ROOT=$(cd "$PKI_ROOT" && pwd -P)
REPO_ROOT=$(cd "$REPO_ROOT" && pwd -P)
case "$PKI_ROOT" in
  "$REPO_ROOT"|"$REPO_ROOT"/*)
    die "PKI_ROOT must remain outside Git: $REPO_ROOT"
    ;;
esac
KEYCLOAK_PKI="$PKI_ROOT/keycloak"
CREDENTIAL_DIR="$PKI_ROOT/credentials"
[[ -s "$PKI_ROOT/kube-context.id" ]] || die "saved context is missing"
expected_context=$(<"$PKI_ROOT/kube-context.id")
current_context=$(kubectl config current-context)
[[ "$current_context" == "$expected_context" ]] || \
  die "kubectl context changed: expected $expected_context, got $current_context"
kubectl get namespace "$LAB_NS" >/dev/null

for file in \
  "$KEYCLOAK_PKI/keycloak.crt" \
  "$KEYCLOAK_PKI/keycloak-key.pem" \
  "$PKI_ROOT/idp-truststore.jks" \
  "$PKI_ROOT/ca/ca.pem"
do
  [[ -s "$file" ]] || die "missing required file: $file"
done

for secret_name in keycloak-bootstrap oauth-kafka-cli oauth-wrong-audience
do
  if kubectl -n "$LAB_NS" get secret "$secret_name" >/dev/null 2>&1; then
    die "$secret_name already exists; do not replace a persisted Keycloak identity"
  fi
done

install -d -m 700 "$CREDENTIAL_DIR"
printf '%s' keycloak-admin > "$CREDENTIAL_DIR/admin-username"
openssl rand -hex 24 > "$CREDENTIAL_DIR/admin-password"
printf '%s' kafka-cli > "$CREDENTIAL_DIR/kafka-cli-client-id"
openssl rand -hex 32 > "$CREDENTIAL_DIR/kafka-cli-client-secret"
printf '%s' kafka-wrong-audience > "$CREDENTIAL_DIR/wrong-audience-client-id"
openssl rand -hex 32 > "$CREDENTIAL_DIR/wrong-audience-client-secret"
chmod 600 "$CREDENTIAL_DIR"/*

kubectl -n "$LAB_NS" create secret tls keycloak-https-tls \
  --cert="$KEYCLOAK_PKI/keycloak.crt" \
  --key="$KEYCLOAK_PKI/keycloak-key.pem" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "$LAB_NS" create secret generic idp-jvm-truststore \
  --from-file=truststore.jks="$PKI_ROOT/idp-truststore.jks" \
  --from-file=ca.pem="$PKI_ROOT/ca/ca.pem" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "$LAB_NS" create secret generic oauth-client-truststore \
  --from-file=truststore.jks="$PKI_ROOT/idp-truststore.jks" \
  --from-file=ca.pem="$PKI_ROOT/ca/ca.pem" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "$LAB_NS" create secret generic keycloak-bootstrap \
  --from-file=username="$CREDENTIAL_DIR/admin-username" \
  --from-file=password="$CREDENTIAL_DIR/admin-password"

kubectl -n "$LAB_NS" create secret generic oauth-kafka-cli \
  --from-file=clientId="$CREDENTIAL_DIR/kafka-cli-client-id" \
  --from-file=clientSecret="$CREDENTIAL_DIR/kafka-cli-client-secret"

kubectl -n "$LAB_NS" create secret generic oauth-wrong-audience \
  --from-file=clientId="$CREDENTIAL_DIR/wrong-audience-client-id" \
  --from-file=clientSecret="$CREDENTIAL_DIR/wrong-audience-client-secret"

kubectl -n "$LAB_NS" get secret \
  keycloak-https-tls idp-jvm-truststore oauth-client-truststore \
  keycloak-bootstrap oauth-kafka-cli oauth-wrong-audience
