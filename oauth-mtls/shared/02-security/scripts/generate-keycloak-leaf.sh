#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'
umask 077

LAB_NS=${LAB_NS:-oauth-mtls-lab}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$LAB_NS"}
LEAF_DAYS=${LEAF_DAYS:-30}
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
REPO_ROOT=$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel)
CONFIG="$SCRIPT_DIR/../keycloak-openssl.cnf"
KEYCLOAK_PKI="$PKI_ROOT/keycloak"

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
[[ -s "$PKI_ROOT/ca/ca.pem" ]] || die "lab CA certificate is missing"
[[ -s "$PKI_ROOT/ca/ca-key.pem" ]] || die "lab CA private key is missing"
[[ -s "$PKI_ROOT/ca/ca-passphrase" ]] || die "lab CA passphrase is missing"
[[ -s "$PKI_ROOT/ca/ca.srl" ]] || die "lab CA serial file is missing"

if [[ -e "$KEYCLOAK_PKI/keycloak-key.pem" || \
      -e "$KEYCLOAK_PKI/keycloak.crt" ]]; then
  die "Keycloak material already exists; inspect it instead of overwriting it"
fi

install -d -m 700 "$KEYCLOAK_PKI"

openssl genpkey \
  -algorithm RSA \
  -pkeyopt rsa_keygen_bits:3072 \
  -out "$KEYCLOAK_PKI/keycloak-key.pem"

openssl req \
  -new \
  -sha256 \
  -key "$KEYCLOAK_PKI/keycloak-key.pem" \
  -config "$CONFIG" \
  -out "$KEYCLOAK_PKI/keycloak.csr.pem"

openssl x509 \
  -req \
  -sha256 \
  -days "$LEAF_DAYS" \
  -in "$KEYCLOAK_PKI/keycloak.csr.pem" \
  -CA "$PKI_ROOT/ca/ca.pem" \
  -CAkey "$PKI_ROOT/ca/ca-key.pem" \
  -passin "file:$PKI_ROOT/ca/ca-passphrase" \
  -CAserial "$PKI_ROOT/ca/ca.srl" \
  -extfile "$CONFIG" \
  -extensions leaf_ext \
  -out "$KEYCLOAK_PKI/keycloak.crt"

chmod 600 "$KEYCLOAK_PKI/keycloak-key.pem"
chmod 644 "$KEYCLOAK_PKI/keycloak.crt"

openssl verify \
  -CAfile "$PKI_ROOT/ca/ca.pem" \
  -purpose sslserver \
  "$KEYCLOAK_PKI/keycloak.crt"
openssl x509 \
  -in "$KEYCLOAK_PKI/keycloak.crt" \
  -checkhost keycloak.oauth-mtls-lab.svc.cluster.local \
  -noout
