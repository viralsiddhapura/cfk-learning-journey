#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

LAB_NS=${LAB_NS:-oauth-mtls-lab}
EXISTING_NS=${EXISTING_NS:-production-mtls}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$LAB_NS"}
LEAF_DAYS=${LEAF_DAYS:-30}
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
REPO_ROOT=$(cd -- "$SCRIPT_DIR/../../../.." && pwd -P)
STATE_DIR=${STATE_DIR:-"$PKI_ROOT/approach-b"}
PREFLIGHT_RECORD=${PREFLIGHT_RECORD:-"$STATE_DIR/preflight.tsv"}

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

[[ $# -eq 1 ]] || \
  die "usage: $0 <generation-name>, for example generation-1"

generation=$1
[[ "$generation" =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ ]] || \
  die "generation name contains unsupported characters"
[[ "$LAB_NS" == oauth-mtls-lab ]] || die "LAB_NS must be oauth-mtls-lab"
[[ "$EXISTING_NS" == production-mtls ]] || \
  die "EXISTING_NS must be production-mtls"
[[ "$LEAF_DAYS" =~ ^[1-9][0-9]*$ ]] || die "LEAF_DAYS must be positive"
(( LEAF_DAYS <= 397 )) || die "LEAF_DAYS must not exceed 397"
mkdir -p "$PKI_ROOT"
PKI_ROOT=$(cd "$PKI_ROOT" && pwd -P)
case "$PKI_ROOT" in
  "$REPO_ROOT"|"$REPO_ROOT"/*)
    die "PKI_ROOT must remain outside Git: $REPO_ROOT"
    ;;
esac
STATE_DIR=${STATE_DIR:-"$PKI_ROOT/approach-b"}
PREFLIGHT_RECORD=${PREFLIGHT_RECORD:-"$STATE_DIR/preflight.tsv"}
[[ -s "$PREFLIGHT_RECORD" ]] || die "run preflight.sh first"

CA_CERT="$PKI_ROOT/ca/ca.pem"
CA_KEY="$PKI_ROOT/ca/ca-key.pem"
CA_PASSWORD_FILE="$PKI_ROOT/ca/ca-passphrase"
CA_SERIAL="$PKI_ROOT/ca/ca.srl"

for path in "$CA_CERT" "$CA_KEY" "$CA_PASSWORD_FILE" "$CA_SERIAL"
do
  [[ -s "$path" ]] || die "required CA file is missing: $path"
done

seconds_required=$((LEAF_DAYS * 86400))
openssl x509 -in "$CA_CERT" -checkend "$seconds_required" -noout >/dev/null || \
  die "the CA expires before the requested listener certificate"

RELEASE_ROOT="$STATE_DIR/releases/$generation"
OUTPUT_DIR="$RELEASE_ROOT/kafka-oauth-listener"
[[ ! -e "$OUTPUT_DIR" ]] || \
  die "generation already exists and will not be overwritten: $OUTPUT_DIR"
install -d -m 700 "$RELEASE_ROOT"
WORK_DIR="$RELEASE_ROOT/.kafka-oauth-listener.tmp.$$"
install -d -m 700 "$WORK_DIR"

cleanup() {
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

OPENSSL_CONFIG="$WORK_DIR/openssl.cnf"
cat > "$OPENSSL_CONFIG" <<EOF
[req]
prompt = no
distinguished_name = dn
req_extensions = req_ext

[dn]
CN = kafka.$EXISTING_NS.svc.cluster.local
O = CFK Learning Lab

[req_ext]
subjectAltName = @alt_names

[leaf_ext]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid,issuer
subjectAltName = @alt_names

[alt_names]
DNS.1 = kafka
DNS.2 = kafka.$EXISTING_NS
DNS.3 = kafka.$EXISTING_NS.svc
DNS.4 = kafka.$EXISTING_NS.svc.cluster.local
DNS.5 = *.kafka.$EXISTING_NS.svc.cluster.local
EOF

openssl genpkey \
  -algorithm RSA \
  -pkeyopt rsa_keygen_bits:3072 \
  -out "$WORK_DIR/privkey.pem"

openssl req \
  -new \
  -sha256 \
  -key "$WORK_DIR/privkey.pem" \
  -config "$OPENSSL_CONFIG" \
  -out "$WORK_DIR/listener.csr.pem"

openssl x509 \
  -req \
  -sha256 \
  -days "$LEAF_DAYS" \
  -in "$WORK_DIR/listener.csr.pem" \
  -CA "$CA_CERT" \
  -CAkey "$CA_KEY" \
  -passin "file:$CA_PASSWORD_FILE" \
  -CAserial "$CA_SERIAL" \
  -extfile "$OPENSSL_CONFIG" \
  -extensions leaf_ext \
  -out "$WORK_DIR/listener.crt.pem"

install -m 644 "$WORK_DIR/listener.crt.pem" "$WORK_DIR/fullchain.pem"
install -m 644 "$CA_CERT" "$WORK_DIR/cacerts.pem"
chmod 600 "$WORK_DIR/privkey.pem"

openssl verify \
  -CAfile "$WORK_DIR/cacerts.pem" \
  -purpose sslserver \
  "$WORK_DIR/listener.crt.pem"

openssl x509 \
  -in "$WORK_DIR/listener.crt.pem" \
  -checkhost "kafka.$EXISTING_NS.svc.cluster.local" \
  -noout

key_fingerprint=$(openssl pkey -in "$WORK_DIR/privkey.pem" -pubout |
  openssl dgst -sha256 | awk '{print $NF}')
certificate_fingerprint=$(openssl x509 -in "$WORK_DIR/listener.crt.pem" -pubkey -noout |
  openssl pkey -pubin -outform PEM |
  openssl dgst -sha256 | awk '{print $NF}')
[[ "$key_fingerprint" == "$certificate_fingerprint" ]] || \
  die "certificate does not match the generated private key"

openssl x509 -in "$WORK_DIR/listener.crt.pem" \
  -noout -subject -issuer -serial -dates -fingerprint -sha256

printf '%s\n' "$generation" > "$WORK_DIR/generation.id"
chmod 600 "$WORK_DIR/generation.id"

mv "$WORK_DIR" "$OUTPUT_DIR"
trap - EXIT

printf 'PASS: generated the listener identity in %s\n' "$OUTPUT_DIR"
printf 'Next: bash oauth-mtls/approach-b/02-security/scripts/publish-secrets.sh %s\n' \
  "$generation"
