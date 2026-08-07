#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

MTLS_NAMESPACE=${MTLS_NAMESPACE:-production-mtls}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$MTLS_NAMESPACE"}
GENERATION=${1:-}
MIN_REMAINING_SECONDS=${MIN_REMAINING_SECONDS:-21600}

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

command -v openssl >/dev/null 2>&1 || die "required command not found: openssl"
openssl_version=$(openssl version)
if [[ "$openssl_version" =~ ^OpenSSL[[:space:]]+([0-9]+)\. ]]; then
  openssl_major=${BASH_REMATCH[1]}
else
  die "OpenSSL 3 or newer is required; found: $openssl_version"
fi
(( openssl_major >= 3 )) || \
  die "OpenSSL 3 or newer is required; found: $openssl_version"

[[ -n "$GENERATION" ]] || die "usage: $0 <generation-name>"
[[ "$MIN_REMAINING_SECONDS" =~ ^[0-9]+$ ]] || \
  die "MIN_REMAINING_SECONDS must be a non-negative integer"
[[ -n "${EXPECTED_CONTEXT:-}" ]] || \
  die "EXPECTED_CONTEXT must be exported before verifying a live generation"

current_context=$(kubectl config current-context)
[[ "$current_context" == "$EXPECTED_CONTEXT" ]] || \
  die "kubectl context changed: expected $EXPECTED_CONTEXT, got $current_context"

kubectl -n "$MTLS_NAMESPACE" wait \
  --for=condition=Ready pod/mtls-client --timeout=5m >/dev/null

for component in kafka kraftcontroller connect schemaregistry controlcenter kafka-admin; do
  local_dir="$PKI_ROOT/releases/$GENERATION/$component"
  local_certificate="$local_dir/fullchain.pem"
  local_ca="$local_dir/cacerts.pem"
  secret_name="tls-$component"

  [[ -s "$local_certificate" ]] || die "missing local certificate: $local_certificate"
  [[ -s "$local_ca" ]] || die "missing local CA: $local_ca"

  local_fingerprint=$(openssl x509 \
    -in "$local_certificate" -noout -fingerprint -sha256)
  local_ca_bundle_digest=$(openssl dgst -sha256 -binary "$local_ca" |
    openssl base64 -A)
  local_not_after=$(openssl x509 \
    -in "$local_certificate" -noout -enddate -dateopt iso_8601)

  secret_certificate_b64=$(kubectl -n "$MTLS_NAMESPACE" get secret "$secret_name" \
    -o jsonpath='{.data.fullchain\.pem}')
  secret_ca_b64=$(kubectl -n "$MTLS_NAMESPACE" get secret "$secret_name" \
    -o jsonpath='{.data.cacerts\.pem}')

  secret_fingerprint=$(printf '%s' "$secret_certificate_b64" |
    openssl base64 -d -A |
    openssl x509 -noout -fingerprint -sha256)
  secret_ca_bundle_digest=$(printf '%s' "$secret_ca_b64" |
    openssl base64 -d -A |
    openssl dgst -sha256 -binary |
    openssl base64 -A)

  [[ "$secret_fingerprint" == "$local_fingerprint" ]] || \
    die "$secret_name leaf certificate does not match $GENERATION"
  [[ "$secret_ca_bundle_digest" == "$local_ca_bundle_digest" ]] || \
    die "$secret_name CA bundle does not match $GENERATION"
  printf '%s' "$secret_certificate_b64" |
    openssl base64 -d -A |
    openssl x509 -checkend "$MIN_REMAINING_SECONDS" -noout || \
    die "$secret_name expires inside the required safety window"

  if [[ "$component" != "kafka-admin" ]]; then
    case "$component" in
      kafka) port=9071 ;;
      kraftcontroller) port=9074 ;;
      connect) port=8083 ;;
      schemaregistry) port=8081 ;;
      controlcenter) port=9021 ;;
    esac

    host="$component.$MTLS_NAMESPACE.svc.cluster.local"
    served_fingerprint=$(kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- \
      bash -o pipefail -ec '
        host=$1
        port=$2
        timeout 30s openssl s_client \
          -connect "$host:$port" \
          -servername "$host" \
          -verify_hostname "$host" \
          -verify_return_error \
          -cert /mnt/client/fullchain.pem \
          -key /mnt/client/privkey.pem \
          -CAfile /mnt/client/cacerts.pem \
          </dev/null 2>/dev/null |
        openssl x509 -noout -fingerprint -sha256
      ' sh "$host" "$port" | tr -d '\r')

    [[ "$served_fingerprint" == "$local_fingerprint" ]] || \
      die "$component serves a certificate that does not match $GENERATION"
  fi

  printf '%-18s %s %s\n' "$component" "$local_not_after" "$local_fingerprint"
done

printf 'PASS: all component Secrets and trust anchors, plus one served endpoint per server component, match %s and remain valid for at least %ss.\n' \
  "$GENERATION" "$MIN_REMAINING_SECONDS"
