#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

MTLS_NAMESPACE=${MTLS_NAMESPACE:-production-mtls}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$MTLS_NAMESPACE"}
GENERATION=${1:-}
EXPECTED_LEAF_DAYS=${EXPECTED_LEAF_DAYS:-2}
MIN_ABSOLUTE_REMAINING_SECONDS=${MIN_ABSOLUTE_REMAINING_SECONDS:-3600}

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

command -v openssl >/dev/null 2>&1 || die "required command not found: openssl"
command -v keytool >/dev/null 2>&1 || die "required command not found: keytool"
openssl_version=$(openssl version)
if [[ "$openssl_version" =~ ^OpenSSL[[:space:]]+([0-9]+)\. ]]; then
  openssl_major=${BASH_REMATCH[1]}
else
  die "OpenSSL 3 or newer is required; found: $openssl_version"
fi
(( openssl_major >= 3 )) || \
  die "OpenSSL 3 or newer is required; found: $openssl_version"

[[ -n "$GENERATION" ]] || die "usage: $0 <generation-name>"
[[ "$EXPECTED_LEAF_DAYS" =~ ^[1-9][0-9]*$ ]] || \
  die "EXPECTED_LEAF_DAYS must be a positive integer"
[[ "$MIN_ABSOLUTE_REMAINING_SECONDS" =~ ^[0-9]+$ ]] || \
  die "MIN_ABSOLUTE_REMAINING_SECONDS must be a non-negative integer"

RELEASE_DIR="$PKI_ROOT/releases/$GENERATION"
CA_CERT="$PKI_ROOT/ca/ca.pem"

[[ -s "$CA_CERT" ]] || die "CA certificate not found: $CA_CERT"
[[ -d "$RELEASE_DIR" ]] || die "generation not found: $RELEASE_DIR"

openssl x509 -in "$CA_CERT" -noout -text |
  grep -q 'CA:TRUE' || die "root certificate does not contain CA:TRUE"

default_fresh_remaining_seconds=$((EXPECTED_LEAF_DAYS * 86400 - 7200))
minimum_remaining_seconds=${MIN_FRESH_REMAINING_SECONDS:-$default_fresh_remaining_seconds}
maximum_remaining_seconds=$((EXPECTED_LEAF_DAYS * 86400 + 3600))
[[ "$minimum_remaining_seconds" =~ ^[1-9][0-9]*$ ]] || \
  die "MIN_FRESH_REMAINING_SECONDS must be a positive integer"
(( minimum_remaining_seconds <= maximum_remaining_seconds )) || \
  die "MIN_FRESH_REMAINING_SECONDS exceeds the expected certificate lifetime window"

printf 'CA\n'
openssl x509 \
  -in "$CA_CERT" \
  -noout \
  -subject \
  -issuer \
  -serial \
  -dates \
  -fingerprint \
  -sha256

for component in kafka kraftcontroller connect schemaregistry controlcenter kafka-admin; do
  component_dir="$RELEASE_DIR/$component"
  certificate="$component_dir/fullchain.pem"
  private_key="$component_dir/privkey.pem"
  ca_bundle="$component_dir/cacerts.pem"

  [[ -s "$certificate" ]] || die "missing certificate: $certificate"
  [[ -s "$private_key" ]] || die "missing private key: $private_key"
  [[ -s "$ca_bundle" ]] || die "missing CA bundle: $ca_bundle"
  cmp -s "$CA_CERT" "$ca_bundle" || \
    die "$component cacerts.pem differs from the stable lab CA"

  cert_key_hash=$(openssl x509 -in "$certificate" -pubkey -noout |
    openssl pkey -pubin -outform DER 2>/dev/null |
    openssl dgst -sha256)
  private_key_hash=$(openssl pkey -in "$private_key" -pubout -outform DER 2>/dev/null |
    openssl dgst -sha256)

  [[ "$cert_key_hash" == "$private_key_hash" ]] || \
    die "$component certificate and private key do not match"

  openssl verify -CAfile "$ca_bundle" "$certificate" >/dev/null

  # ALLOW_STALE_CERTIFICATE relaxes the fresh-generation window for a
  # deliberate rollback, but it must never permit an expired or imminently
  # expiring identity to be published.
  openssl x509 \
    -checkend "$MIN_ABSOLUTE_REMAINING_SECONDS" \
    -noout \
    -in "$certificate" >/dev/null || \
    die "$component certificate is expired or has less than ${MIN_ABSOLUTE_REMAINING_SECONDS}s remaining"

  if ! openssl x509 -checkend "$minimum_remaining_seconds" -noout -in "$certificate" >/dev/null; then
    if [[ "${ALLOW_STALE_CERTIFICATE:-no}" != "yes" ]]; then
      die "$component certificate has less than ${minimum_remaining_seconds}s remaining"
    fi
    printf 'WARNING: %s certificate is inside the freshness window; explicit override is active.\n' \
      "$component" >&2
  fi

  if openssl x509 -checkend "$maximum_remaining_seconds" -noout -in "$certificate" >/dev/null; then
    die "$component certificate is valid longer than the expected ${EXPECTED_LEAF_DAYS}-day lab window"
  fi

  subject_rfc2253=$(openssl x509 -in "$certificate" -noout -subject -nameopt RFC2253)
  if [[ "$subject_rfc2253" =~ CN=([A-Za-z0-9._-]+) ]]; then
    mapped_principal=${BASH_REMATCH[1]}
  else
    die "$component certificate subject cannot be mapped to a CN principal: $subject_rfc2253"
  fi

  [[ "$mapped_principal" == "$component" ]] || \
    die "$component certificate maps to unexpected principal: $mapped_principal"

  if [[ "$component" == "kafka-admin" ]]; then
    openssl verify -CAfile "$ca_bundle" -purpose sslclient "$certificate" >/dev/null
  else
    openssl verify -CAfile "$ca_bundle" -purpose sslserver "$certificate" >/dev/null
    openssl verify -CAfile "$ca_bundle" -purpose sslclient "$certificate" >/dev/null
    openssl x509 \
      -in "$certificate" \
      -checkhost "$component.$MTLS_NAMESPACE.svc.cluster.local" \
      -noout >/dev/null
    openssl x509 \
      -in "$certificate" \
      -checkhost "$component-0.$component.$MTLS_NAMESPACE.svc.cluster.local" \
      -noout >/dev/null
  fi

  if [[ "$component" == "controlcenter" ]]; then
    openssl x509 -in "$certificate" -checkhost localhost -noout >/dev/null
    openssl x509 -in "$certificate" -checkip 127.0.0.1 -noout >/dev/null
  fi

  printf '\n%s\n' "$component"
  openssl x509 \
    -in "$certificate" \
    -noout \
    -subject \
    -issuer \
    -serial \
    -dates \
    -fingerprint \
    -sha256
  openssl x509 -in "$certificate" -noout -ext extendedKeyUsage
  openssl x509 -in "$certificate" -noout -ext subjectAltName 2>/dev/null || true
  printf 'mappedPrincipal=%s\n' "$mapped_principal"
done

admin_dir="$RELEASE_DIR/kafka-admin"
for file in keystore.p12 truststore.p12 client.properties trust-only.properties; do
  [[ -s "$admin_dir/$file" ]] || die "missing Kafka admin file: $admin_dir/$file"
done

store_password=$(sed -n 's/^ssl.keystore.password=//p' \
  "$admin_dir/client.properties")
[[ -n "$store_password" ]] || die "Kafka admin store password is missing"

keytool -list \
  -keystore "$admin_dir/keystore.p12" \
  -storetype PKCS12 \
  -storepass "$store_password" >/dev/null
keytool -list \
  -keystore "$admin_dir/truststore.p12" \
  -storetype PKCS12 \
  -storepass "$store_password" >/dev/null

admin_pem_fingerprint=$(openssl x509 \
  -in "$admin_dir/fullchain.pem" -noout -fingerprint -sha256)
admin_store_fingerprint=$(keytool -exportcert -rfc \
  -alias kafka-admin \
  -keystore "$admin_dir/keystore.p12" \
  -storetype PKCS12 \
  -storepass "$store_password" |
  openssl x509 -noout -fingerprint -sha256)
[[ "$admin_store_fingerprint" == "$admin_pem_fingerprint" ]] || \
  die "Kafka admin keystore certificate differs from fullchain.pem"

ca_fingerprint=$(openssl x509 -in "$CA_CERT" -noout -fingerprint -sha256)
admin_trust_fingerprint=$(keytool -exportcert -rfc \
  -alias cfk-mtls-lab-ca \
  -keystore "$admin_dir/truststore.p12" \
  -storetype PKCS12 \
  -storepass "$store_password" |
  openssl x509 -noout -fingerprint -sha256)
[[ "$admin_trust_fingerprint" == "$ca_fingerprint" ]] || \
  die "Kafka admin truststore CA differs from the stable lab CA"

admin_pem_key_hash=$(openssl pkey \
  -in "$admin_dir/privkey.pem" -pubout -outform DER 2>/dev/null |
  openssl dgst -sha256)
admin_store_key_hash=$(openssl pkcs12 \
  -in "$admin_dir/keystore.p12" \
  -passin "pass:$store_password" \
  -nocerts -nodes 2>/dev/null |
  openssl pkey -pubout -outform DER 2>/dev/null |
  openssl dgst -sha256)
[[ "$admin_store_key_hash" == "$admin_pem_key_hash" ]] || \
  die "Kafka admin keystore private key differs from privkey.pem"

printf '\nAll certificate chains, purposes, SANs, key pairs, principals, validity windows, and admin stores are valid.\n'
