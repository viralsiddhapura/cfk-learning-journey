#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd -- "$SCRIPT_DIR/../../../.." && pwd)

LAB_NS=${LAB_NS:-oauth-mtls-lab}
EXISTING_NS=${EXISTING_NS:-production-mtls}
KAFKA_NAME=${KAFKA_NAME:-kafka}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$LAB_NS"}
EXPECTED_CONTEXT=${EXPECTED_CONTEXT:-}
TRUSTSTORE_PASSWORD=${TRUSTSTORE_PASSWORD:-changeit}

BASE_MANIFEST=${BASE_MANIFEST:-"$REPO_ROOT/production-mtls/03-components/kafka.yaml"}
VARIANT_MANIFEST=${VARIANT_MANIFEST:-"$REPO_ROOT/oauth-mtls/approach-b/03-components/kafka.yaml"}
STATE_DIR=${STATE_DIR:-"$PKI_ROOT/approach-b"}
PREFLIGHT_RECORD=${PREFLIGHT_RECORD:-"$STATE_DIR/preflight.tsv"}
OWNER=cfk-oauth-mtls-lab

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

for command_name in kubectl jq openssl keytool shasum
do
  command -v "$command_name" >/dev/null 2>&1 || \
    die "required command is unavailable: $command_name"
done

[[ $# -eq 1 ]] || die "usage: $0 <generation-name>"
generation=$1
[[ "$generation" =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ ]] || \
  die "generation name contains unsupported characters"
[[ "$LAB_NS" == oauth-mtls-lab ]] || die "LAB_NS must be oauth-mtls-lab"
[[ "$EXISTING_NS" == production-mtls ]] || \
  die "EXISTING_NS must be production-mtls"
[[ -n "$EXPECTED_CONTEXT" ]] || die "export EXPECTED_CONTEXT first"
[[ -s "$PREFLIGHT_RECORD" ]] || die "run preflight.sh first"

IFS=$'\t' read -r \
  preflight_context preflight_namespace preflight_uid preflight_generation \
  preflight_image preflight_spec_hash preflight_base_hash \
  preflight_variant_hash preflight_timestamp < "$PREFLIGHT_RECORD"

current_context=$(kubectl config current-context)
[[ "$current_context" == "$EXPECTED_CONTEXT" ]] || \
  die "current context is $current_context, expected $EXPECTED_CONTEXT"
[[ "$current_context" == "$preflight_context" ]] || \
  die "Kubernetes context changed after preflight"
[[ "$preflight_namespace" == "$EXISTING_NS" ]] || \
  die "preflight targeted another namespace"

current_kafka_json=$(kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -o json)
current_uid=$(printf '%s' "$current_kafka_json" | jq -r '.metadata.uid')
current_generation=$(printf '%s' "$current_kafka_json" | jq -r '.metadata.generation')
current_image=$(printf '%s' "$current_kafka_json" | jq -r '.spec.image.application')
current_spec_hash=$(printf '%s' "$current_kafka_json" | jq -S -c '.spec' |
  shasum -a 256 | awk '{print $1}')
current_base_hash=$(shasum -a 256 "$BASE_MANIFEST" | awk '{print $1}')
current_variant_hash=$(shasum -a 256 "$VARIANT_MANIFEST" | awk '{print $1}')

[[ "$current_uid" == "$preflight_uid" ]] || die "Kafka object UID changed"
[[ "$current_generation" == "$preflight_generation" ]] || \
  die "Kafka generation changed after preflight"
[[ "$current_image" == "$preflight_image" ]] || die "Kafka image changed"
[[ "$current_spec_hash" == "$preflight_spec_hash" ]] || \
  die "Kafka spec changed after preflight"
[[ "$current_base_hash" == "$preflight_base_hash" ]] || \
  die "the original Kafka source changed after preflight"
[[ "$current_variant_hash" == "$preflight_variant_hash" ]] || \
  die "the Approach B Kafka variant changed after preflight"

CERT_DIR="$STATE_DIR/releases/$generation/kafka-oauth-listener"
for path in \
  "$CERT_DIR/fullchain.pem" \
  "$CERT_DIR/privkey.pem" \
  "$CERT_DIR/cacerts.pem" \
  "$PKI_ROOT/idp-truststore.jks" \
  "$PKI_ROOT/ca/ca.pem"
do
  [[ -s "$path" ]] || die "required file is missing: $path"
done

[[ "$(<"$CERT_DIR/generation.id")" == "$generation" ]] || \
  die "certificate generation marker does not match"

openssl verify \
  -CAfile "$CERT_DIR/cacerts.pem" \
  -purpose sslserver \
  "$CERT_DIR/fullchain.pem" >/dev/null
openssl x509 -in "$CERT_DIR/fullchain.pem" \
  -checkhost "kafka.$EXISTING_NS.svc.cluster.local" -noout >/dev/null
keytool -list \
  -keystore "$PKI_ROOT/idp-truststore.jks" \
  -storepass "$TRUSTSTORE_PASSWORD" >/dev/null

assert_owned_or_absent() {
  local secret_name=$1
  local existing_owner
  local existing_generation

  if ! kubectl -n "$EXISTING_NS" get secret "$secret_name" >/dev/null 2>&1
  then
    return 0
  fi

  existing_owner=$(kubectl -n "$EXISTING_NS" get secret "$secret_name" \
    -o jsonpath='{.metadata.labels.app\.kubernetes\.io/managed-by}')
  existing_generation=$(kubectl -n "$EXISTING_NS" get secret "$secret_name" \
    -o jsonpath='{.metadata.annotations.cfk-learning\.confluent\.io/generation}')

  [[ "$existing_owner" == "$OWNER" ]] || \
    die "Secret $secret_name exists but is not owned by this lab"
  [[ "$existing_generation" == "$generation" ]] || \
    die "Secret $secret_name belongs to generation $existing_generation, not $generation"
}

assert_owned_or_absent tls-kafka-oauth
assert_owned_or_absent idp-jvm-truststore

kubectl -n "$EXISTING_NS" create secret generic tls-kafka-oauth \
  --from-file=fullchain.pem="$CERT_DIR/fullchain.pem" \
  --from-file=privkey.pem="$CERT_DIR/privkey.pem" \
  --from-file=cacerts.pem="$CERT_DIR/cacerts.pem" \
  --dry-run=client -o json |
  jq --arg owner "$OWNER" --arg generation "$generation" '
    .metadata.labels["app.kubernetes.io/managed-by"] = $owner |
    .metadata.annotations["cfk-learning.confluent.io/generation"] = $generation
  ' |
  kubectl apply -f - >/dev/null

kubectl -n "$EXISTING_NS" create secret generic idp-jvm-truststore \
  --from-file=truststore.jks="$PKI_ROOT/idp-truststore.jks" \
  --from-file=ca.pem="$PKI_ROOT/ca/ca.pem" \
  --dry-run=client -o json |
  jq --arg owner "$OWNER" --arg generation "$generation" '
    .metadata.labels["app.kubernetes.io/managed-by"] = $owner |
    .metadata.annotations["cfk-learning.confluent.io/generation"] = $generation
  ' |
  kubectl apply -f - >/dev/null

for secret_name in tls-kafka-oauth idp-jvm-truststore
do
  kubectl -n "$EXISTING_NS" get secret "$secret_name" -o json |
    jq -r '[.metadata.name,
            .metadata.resourceVersion,
            .metadata.labels["app.kubernetes.io/managed-by"],
            .metadata.annotations["cfk-learning.confluent.io/generation"],
            (.data | keys | join(","))] | @tsv'
done

printf 'PASS: published listener and IdP trust Secrets for generation %s\n' \
  "$generation"
