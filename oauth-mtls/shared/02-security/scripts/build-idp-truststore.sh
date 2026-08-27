#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'
umask 077

LAB_NS=${LAB_NS:-oauth-mtls-lab}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$LAB_NS"}
CP_IMAGE=${CP_IMAGE:-docker.io/confluentinc/cp-server:7.9.8}
TRUSTSTORE_PASSWORD=${TRUSTSTORE_PASSWORD:-changeit}
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
REPO_ROOT=$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel)
CP_DEFAULT_CACERTS="$PKI_ROOT/cp-default-cacerts"
TARGET="$PKI_ROOT/idp-truststore.jks"
TEMP_TARGET="$PKI_ROOT/.idp-truststore.jks.$$"

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

command -v docker >/dev/null 2>&1 || die "docker is required"
command -v keytool >/dev/null 2>&1 || die "keytool is required"
mkdir -p "$PKI_ROOT"
PKI_ROOT=$(cd "$PKI_ROOT" && pwd -P)
REPO_ROOT=$(cd "$REPO_ROOT" && pwd -P)
case "$PKI_ROOT" in
  "$REPO_ROOT"|"$REPO_ROOT"/*)
    die "PKI_ROOT must remain outside Git: $REPO_ROOT"
    ;;
esac
CP_DEFAULT_CACERTS="$PKI_ROOT/cp-default-cacerts"
TARGET="$PKI_ROOT/idp-truststore.jks"
TEMP_TARGET="$PKI_ROOT/.idp-truststore.jks.$$"
[[ -s "$PKI_ROOT/ca/ca.pem" ]] || die "lab CA certificate is missing"
[[ "$TRUSTSTORE_PASSWORD" == changeit ]] || \
  die "the pinned CP image default cacerts password is expected to be changeit"

docker image inspect "$CP_IMAGE" >/dev/null 2>&1 || docker pull "$CP_IMAGE"

cp_java_home=$(docker run --rm \
  --entrypoint /bin/sh \
  "$CP_IMAGE" \
  -ec 'dirname "$(dirname "$(readlink -f "$(command -v java)")")"')

container_id=$(docker create "$CP_IMAGE")
cleanup() {
  docker rm -f "$container_id" >/dev/null 2>&1 || true
  rm -f "$TEMP_TARGET"
}
trap cleanup EXIT

docker cp -L \
  "$container_id:$cp_java_home/lib/security/cacerts" \
  "$CP_DEFAULT_CACERTS"

keytool -list \
  -keystore "$CP_DEFAULT_CACERTS" \
  -storepass "$TRUSTSTORE_PASSWORD" >/dev/null

keytool -importkeystore \
  -noprompt \
  -srckeystore "$CP_DEFAULT_CACERTS" \
  -srcstorepass "$TRUSTSTORE_PASSWORD" \
  -destkeystore "$TEMP_TARGET" \
  -deststoretype JKS \
  -deststorepass "$TRUSTSTORE_PASSWORD" >/dev/null

keytool -importcert \
  -noprompt \
  -alias oauth-mtls-lab-ca \
  -file "$PKI_ROOT/ca/ca.pem" \
  -keystore "$TEMP_TARGET" \
  -storepass "$TRUSTSTORE_PASSWORD" >/dev/null

keytool -list \
  -keystore "$TEMP_TARGET" \
  -storepass "$TRUSTSTORE_PASSWORD" \
  -alias oauth-mtls-lab-ca >/dev/null

mv "$TEMP_TARGET" "$TARGET"
chmod 600 "$TARGET" "$CP_DEFAULT_CACERTS"
printf 'Created composite truststore: %s\n' "$TARGET"
