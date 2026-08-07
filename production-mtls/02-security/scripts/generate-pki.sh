#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'
umask 077

MTLS_NAMESPACE=${MTLS_NAMESPACE:-production-mtls}
LEAF_DAYS=${LEAF_DAYS:-2}
CA_DAYS=${CA_DAYS:-365}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$MTLS_NAMESPACE"}
GENERATION=${1:-}
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

require_command openssl
require_command keytool
require_command git

openssl_version=$(openssl version)
if [[ "$openssl_version" =~ ^OpenSSL[[:space:]]+([0-9]+)\. ]]; then
  openssl_major=${BASH_REMATCH[1]}
else
  die "OpenSSL 3 or newer is required; found: $openssl_version"
fi
(( openssl_major >= 3 )) || \
  die "OpenSSL 3 or newer is required; found: $openssl_version"

[[ -n "$GENERATION" ]] || die "usage: $0 <generation-name>"
[[ "$GENERATION" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || \
  die "generation name may contain only letters, numbers, dots, underscores, and hyphens"
[[ ${#MTLS_NAMESPACE} -le 63 && \
   "$MTLS_NAMESPACE" =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ ]] || \
  die "MTLS_NAMESPACE must be a valid DNS-1123 label of at most 63 characters"
[[ "$LEAF_DAYS" =~ ^[1-9][0-9]*$ ]] || die "LEAF_DAYS must be a positive integer"
[[ "$CA_DAYS" =~ ^[1-9][0-9]*$ ]] || die "CA_DAYS must be a positive integer"
(( CA_DAYS > LEAF_DAYS )) || die "CA_DAYS must be greater than LEAF_DAYS"

mkdir -p "$PKI_ROOT"
PKI_ROOT=$(cd "$PKI_ROOT" && pwd -P)
REPO_ROOT=$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel 2>/dev/null || true)
if [[ -n "$REPO_ROOT" ]]; then
  REPO_ROOT=$(cd "$REPO_ROOT" && pwd -P)
  case "$PKI_ROOT" in
    "$REPO_ROOT"|"$REPO_ROOT"/*)
      die "PKI_ROOT must be outside the Git repository: $REPO_ROOT"
      ;;
  esac
fi

CA_DIR="$PKI_ROOT/ca"
FINAL_RELEASE_DIR="$PKI_ROOT/releases/$GENERATION"
RELEASE_DIR="$PKI_ROOT/releases/.${GENERATION}.tmp.$$"
CA_KEY="$CA_DIR/ca-key.pem"
CA_CERT="$CA_DIR/ca.pem"
CA_PASS="$CA_DIR/ca-passphrase"
CA_SERIAL="$CA_DIR/ca.srl"
LOCK_DIR="$CA_DIR/.issue.lock"

[[ ! -e "$FINAL_RELEASE_DIR" ]] || die "generation already exists: $FINAL_RELEASE_DIR"
[[ ! -e "$RELEASE_DIR" ]] || die "temporary generation path already exists: $RELEASE_DIR"
mkdir -p "$CA_DIR" "$RELEASE_DIR"

lock_acquired=no
generation_complete=no

cleanup() {
  if [[ "$lock_acquired" == "yes" ]]; then
    rmdir "$LOCK_DIR" 2>/dev/null || true
  fi

  if [[ "$generation_complete" != "yes" && -d "$RELEASE_DIR" ]]; then
    rm -rf -- "$RELEASE_DIR"
  fi
}

trap cleanup EXIT

mkdir "$LOCK_DIR" 2>/dev/null || \
  die "another certificate issuance may be running; lock exists: $LOCK_DIR"
lock_acquired=yes

validate_ca() {
  local cert_key_hash
  local private_key_hash
  local minimum_ca_seconds=$(( (LEAF_DAYS + 1) * 86400 ))

  openssl pkey \
    -in "$CA_KEY" \
    -passin "file:$CA_PASS" \
    -check \
    -noout >/dev/null

  cert_key_hash=$(openssl x509 -in "$CA_CERT" -pubkey -noout |
    openssl pkey -pubin -outform DER 2>/dev/null |
    openssl dgst -sha256)
  private_key_hash=$(openssl pkey -in "$CA_KEY" -passin "file:$CA_PASS" -pubout -outform DER 2>/dev/null |
    openssl dgst -sha256)

  [[ "$cert_key_hash" == "$private_key_hash" ]] || \
    die "CA certificate and private key do not match"

  openssl x509 -in "$CA_CERT" -noout -text |
    grep -q 'CA:TRUE' || die "CA certificate does not contain CA:TRUE"

  openssl verify -CAfile "$CA_CERT" "$CA_CERT" >/dev/null
  openssl x509 -in "$CA_CERT" -checkend "$minimum_ca_seconds" -noout >/dev/null || \
    die "CA expires too soon to issue a ${LEAF_DAYS}-day leaf plus a one-day safety margin"
}

create_ca() {
  local ca_config="$CA_DIR/ca.cnf"

  if [[ -e "$CA_KEY" || -e "$CA_CERT" || -e "$CA_PASS" ]]; then
    [[ -s "$CA_KEY" && -s "$CA_CERT" && -s "$CA_PASS" ]] || \
      die "partial CA state found in $CA_DIR; repair it instead of regenerating"
    validate_ca
    return
  fi

  openssl rand -base64 48 >"$CA_PASS"

  openssl genpkey \
    -quiet \
    -algorithm RSA \
    -aes-256-cbc \
    -pkeyopt rsa_keygen_bits:4096 \
    -pass "file:$CA_PASS" \
    -out "$CA_KEY"

  {
    printf '%s\n' \
      '[req]' \
      'prompt = no' \
      'distinguished_name = dn' \
      'x509_extensions = v3_ca' \
      '' \
      '[dn]' \
      "CN = CFK $MTLS_NAMESPACE Lab Root CA" \
      'O = CFK Learning Lab' \
      '' \
      '[v3_ca]' \
      'basicConstraints = critical,CA:TRUE,pathlen:0' \
      'keyUsage = critical,keyCertSign,cRLSign' \
      'subjectKeyIdentifier = hash' \
      'authorityKeyIdentifier = keyid:always,issuer'
  } >"$ca_config"

  openssl req \
    -new \
    -x509 \
    -sha256 \
    -days "$CA_DAYS" \
    -key "$CA_KEY" \
    -passin "file:$CA_PASS" \
    -config "$ca_config" \
    -extensions v3_ca \
    -out "$CA_CERT"

  chmod 600 "$CA_KEY" "$CA_PASS"
  chmod 644 "$CA_CERT"
  validate_ca
}

write_server_sans() {
  local component=$1

  printf '%s\n' \
    "DNS.1 = $component" \
    "DNS.2 = $component.$MTLS_NAMESPACE" \
    "DNS.3 = $component.$MTLS_NAMESPACE.svc" \
    "DNS.4 = $component.$MTLS_NAMESPACE.svc.cluster.local" \
    "DNS.5 = *.$component.$MTLS_NAMESPACE.svc" \
    "DNS.6 = *.$component.$MTLS_NAMESPACE.svc.cluster.local"

  # This lab opens Control Center through kubectl port-forward. These two SANs
  # make its short-lived certificate valid for that local browser endpoint.
  if [[ "$component" == "controlcenter" ]]; then
    printf '%s\n' \
      'DNS.7 = localhost' \
      'IP.1 = 127.0.0.1'
  fi
}

issue_dual_role_certificate() {
  local component=$1
  local common_name=$2
  local component_dir="$RELEASE_DIR/$component"
  local config="$component_dir/openssl.cnf"

  mkdir -p "$component_dir"

  {
    printf '%s\n' \
      '[req]' \
      'prompt = no' \
      'distinguished_name = dn' \
      'req_extensions = req_ext' \
      '' \
      '[dn]' \
      "CN = $common_name" \
      'O = CFK Learning Lab' \
      '' \
      '[req_ext]' \
      'subjectAltName = @alt_names' \
      '' \
      '[leaf_ext]' \
      'basicConstraints = critical,CA:FALSE' \
      'keyUsage = critical,digitalSignature,keyEncipherment' \
      'extendedKeyUsage = serverAuth,clientAuth' \
      'subjectKeyIdentifier = hash' \
      'authorityKeyIdentifier = keyid,issuer' \
      'subjectAltName = @alt_names' \
      '' \
      '[alt_names]'
    write_server_sans "$component"
  } >"$config"

  openssl genpkey \
    -quiet \
    -algorithm RSA \
    -pkeyopt rsa_keygen_bits:3072 \
    -out "$component_dir/privkey.pem"

  openssl req \
    -new \
    -sha256 \
    -key "$component_dir/privkey.pem" \
    -config "$config" \
    -out "$component_dir/request.csr.pem"

  openssl x509 \
    -req \
    -sha256 \
    -days "$LEAF_DAYS" \
    -in "$component_dir/request.csr.pem" \
    -CA "$CA_CERT" \
    -CAkey "$CA_KEY" \
    -passin "file:$CA_PASS" \
    -CAserial "$CA_SERIAL" \
    -CAcreateserial \
    -extfile "$config" \
    -extensions leaf_ext \
    -out "$component_dir/fullchain.pem"

  cp "$CA_CERT" "$component_dir/cacerts.pem"
  chmod 600 "$component_dir/privkey.pem"
  chmod 644 "$component_dir/fullchain.pem" "$component_dir/cacerts.pem"

  openssl verify -CAfile "$CA_CERT" -purpose sslserver "$component_dir/fullchain.pem" >/dev/null
  openssl verify -CAfile "$CA_CERT" -purpose sslclient "$component_dir/fullchain.pem" >/dev/null
}

issue_client_certificate() {
  local component=$1
  local common_name=$2
  local component_dir="$RELEASE_DIR/$component"
  local config="$component_dir/openssl.cnf"

  mkdir -p "$component_dir"

  {
    printf '%s\n' \
      '[req]' \
      'prompt = no' \
      'distinguished_name = dn' \
      '' \
      '[dn]' \
      "CN = $common_name" \
      'O = CFK Learning Lab' \
      '' \
      '[leaf_ext]' \
      'basicConstraints = critical,CA:FALSE' \
      'keyUsage = critical,digitalSignature' \
      'extendedKeyUsage = clientAuth' \
      'subjectKeyIdentifier = hash' \
      'authorityKeyIdentifier = keyid,issuer'
  } >"$config"

  openssl genpkey \
    -quiet \
    -algorithm RSA \
    -pkeyopt rsa_keygen_bits:3072 \
    -out "$component_dir/privkey.pem"

  openssl req \
    -new \
    -sha256 \
    -key "$component_dir/privkey.pem" \
    -config "$config" \
    -out "$component_dir/request.csr.pem"

  openssl x509 \
    -req \
    -sha256 \
    -days "$LEAF_DAYS" \
    -in "$component_dir/request.csr.pem" \
    -CA "$CA_CERT" \
    -CAkey "$CA_KEY" \
    -passin "file:$CA_PASS" \
    -CAserial "$CA_SERIAL" \
    -CAcreateserial \
    -extfile "$config" \
    -extensions leaf_ext \
    -out "$component_dir/fullchain.pem"

  cp "$CA_CERT" "$component_dir/cacerts.pem"
  chmod 600 "$component_dir/privkey.pem"
  chmod 644 "$component_dir/fullchain.pem" "$component_dir/cacerts.pem"

  openssl verify -CAfile "$CA_CERT" -purpose sslclient "$component_dir/fullchain.pem" >/dev/null
}

create_admin_client_files() {
  local component_dir="$RELEASE_DIR/kafka-admin"
  local store_password

  store_password=$(openssl rand -hex 24)

  openssl pkcs12 \
    -export \
    -name kafka-admin \
    -inkey "$component_dir/privkey.pem" \
    -in "$component_dir/fullchain.pem" \
    -certfile "$component_dir/cacerts.pem" \
    -passout "pass:$store_password" \
    -out "$component_dir/keystore.p12"

  keytool -importcert \
    -noprompt \
    -alias cfk-mtls-lab-ca \
    -file "$component_dir/cacerts.pem" \
    -keystore "$component_dir/truststore.p12" \
    -storetype PKCS12 \
    -storepass "$store_password" >/dev/null

  {
    printf '%s\n' \
      'security.protocol=SSL' \
      'ssl.keystore.type=PKCS12' \
      'ssl.keystore.location=/mnt/client/keystore.p12' \
      "ssl.keystore.password=$store_password" \
      "ssl.key.password=$store_password" \
      'ssl.truststore.type=PKCS12' \
      'ssl.truststore.location=/mnt/client/truststore.p12' \
      "ssl.truststore.password=$store_password" \
      'ssl.endpoint.identification.algorithm=https'
  } >"$component_dir/client.properties"

  {
    printf '%s\n' \
      'security.protocol=SSL' \
      'ssl.truststore.type=PKCS12' \
      'ssl.truststore.location=/mnt/client/truststore.p12' \
      "ssl.truststore.password=$store_password" \
      'ssl.endpoint.identification.algorithm=https'
  } >"$component_dir/trust-only.properties"

  chmod 600 \
    "$component_dir/keystore.p12" \
    "$component_dir/truststore.p12" \
    "$component_dir/client.properties" \
    "$component_dir/trust-only.properties"
}

create_ca

issue_dual_role_certificate kafka kafka
issue_dual_role_certificate kraftcontroller kraftcontroller
issue_dual_role_certificate connect connect
issue_dual_role_certificate schemaregistry schemaregistry
issue_dual_role_certificate controlcenter controlcenter
issue_client_certificate kafka-admin kafka-admin
create_admin_client_files

mv "$RELEASE_DIR" "$FINAL_RELEASE_DIR"
RELEASE_DIR="$FINAL_RELEASE_DIR"
ln -sfn "$FINAL_RELEASE_DIR" "$PKI_ROOT/latest-generated"
generation_complete=yes

printf 'Created generation: %s\n' "$FINAL_RELEASE_DIR"
printf 'Configured leaf validity: %s day(s)\n' "$LEAF_DAYS"
printf 'CA '
openssl x509 -in "$CA_CERT" -noout -enddate
for component in kafka kraftcontroller connect schemaregistry controlcenter kafka-admin; do
  printf '%s ' "$component"
  openssl x509 \
    -in "$FINAL_RELEASE_DIR/$component/fullchain.pem" \
    -noout -enddate
done
printf 'The CA private key remains outside Kubernetes at: %s\n' "$CA_KEY"
printf 'Next: run inspect-generation.sh %s before publishing any Secret.\n' "$GENERATION"
