#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

MTLS_NAMESPACE=${MTLS_NAMESPACE:-production-mtls}
BOOTSTRAP_ENDPOINT=${BOOTSTRAP_ENDPOINT:-"kafka.$MTLS_NAMESPACE.svc.cluster.local:9071"}

[[ -n "${EXPECTED_CONTEXT:-}" ]] || {
  printf 'ERROR: EXPECTED_CONTEXT must be exported before testing mTLS\n' >&2
  exit 1
}
current_context=$(kubectl config current-context)
[[ "$current_context" == "$EXPECTED_CONTEXT" ]] || {
  printf 'ERROR: kubectl context changed: expected %s, got %s\n' \
    "$EXPECTED_CONTEXT" "$current_context" >&2
  exit 1
}

kubectl -n "$MTLS_NAMESPACE" wait \
  --for=condition=Ready \
  pod/mtls-client \
  --timeout=10m

printf 'Positive test: a trusted client certificate must list Kafka topics.\n'
kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- \
  timeout 30s \
  kafka-topics \
  --bootstrap-server "$BOOTSTRAP_ENDPOINT" \
  --command-config /mnt/client/client.properties \
  --list

printf 'Negative test: trusting the CA without presenting a client certificate must fail.\n'
set +e
negative_output=$(kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- \
  timeout 30s \
  kafka-topics \
  --bootstrap-server "$BOOTSTRAP_ENDPOINT" \
  --command-config /mnt/client/trust-only.properties \
  --list 2>&1)
negative_status=$?
set -e

if (( negative_status == 0 )); then
  printf 'ERROR: no-certificate client unexpectedly authenticated.\n' >&2
  exit 1
fi

printf '%s\n' "$negative_output"

if ! grep -Eiq \
  'ssl handshake failed|sslauthenticationexception|bad_certificate|certificate_required|handshake_failure|failed authentication' \
  <<<"$negative_output"; then
  printf 'ERROR: the negative command failed, but not with a recognizable TLS client-certificate rejection.\n' >&2
  exit 1
fi

printf 'Negative test: a client certificate signed by an untrusted CA must fail.\n'
set +e
untrusted_output=$(kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- sh -ec '
  host="kafka.'"$MTLS_NAMESPACE"'.svc.cluster.local"
  workdir=/tmp/untrusted-mtls.$$
  mkdir -m 700 "$workdir"
  trap '\''rm -rf "$workdir"'\'' EXIT

  openssl req -new -x509 -newkey rsa:2048 -nodes -days 1 \
    -subj /CN=untrusted-test \
    -keyout "$workdir/client.key" \
    -out "$workdir/client.crt" >/dev/null 2>&1

  timeout 30s openssl s_client -brief \
    -connect "$host:9071" \
    -servername "$host" \
    -verify_hostname "$host" \
    -verify_return_error \
    -CAfile /mnt/client/cacerts.pem \
    -cert "$workdir/client.crt" \
    -key "$workdir/client.key" \
    </dev/null
' 2>&1)
untrusted_status=$?
set -e

if (( untrusted_status == 0 )); then
  printf 'ERROR: an untrusted client certificate unexpectedly authenticated.\n' >&2
  exit 1
fi

printf '%s\n' "$untrusted_output"
if ! grep -Eiq \
  'unknown ca|certificate unknown|bad certificate|handshake failure|failed authentication|alert.*certificate' \
  <<<"$untrusted_output"; then
  printf 'ERROR: the untrusted-certificate command failed, but not with a recognizable TLS trust rejection.\n' >&2
  exit 1
fi

printf 'Control test: the certificate-bearing client must still work after the rejection.\n'
kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- \
  timeout 30s \
  kafka-topics \
  --bootstrap-server "$BOOTSTRAP_ENDPOINT" \
  --command-config /mnt/client/client.properties \
  --list

printf 'PASS: the mTLS listener rejected both a missing certificate and a certificate from an untrusted CA.\n'
