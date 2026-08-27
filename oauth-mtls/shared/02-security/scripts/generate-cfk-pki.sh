#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'
umask 077

LAB_NS=${LAB_NS:-oauth-mtls-lab}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$LAB_NS"}
LEAF_DAYS=${LEAF_DAYS:-30}
CA_DAYS=${CA_DAYS:-365}
GENERATION=${1:-}
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
REPO_ROOT=$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel)

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

[[ "$LAB_NS" == oauth-mtls-lab ]] || die "LAB_NS must be oauth-mtls-lab"
[[ -n "$GENERATION" ]] || die "usage: $0 <generation-name>"
mkdir -p "$PKI_ROOT"
PKI_ROOT=$(cd "$PKI_ROOT" && pwd -P)
REPO_ROOT=$(cd "$REPO_ROOT" && pwd -P)
case "$PKI_ROOT" in
  "$REPO_ROOT"|"$REPO_ROOT"/*)
    die "PKI_ROOT must remain outside Git: $REPO_ROOT"
    ;;
esac
[[ -s "$PKI_ROOT/kube-context.id" ]] || \
  die "initialize $PKI_ROOT/kube-context.id after verifying the target cluster"

expected_context=$(<"$PKI_ROOT/kube-context.id")
current_context=$(kubectl config current-context)
[[ "$current_context" == "$expected_context" ]] || \
  die "kubectl context changed: expected $expected_context, got $current_context"

MTLS_NAMESPACE="$LAB_NS" \
PKI_ROOT="$PKI_ROOT" \
LEAF_DAYS="$LEAF_DAYS" \
CA_DAYS="$CA_DAYS" \
  "$REPO_ROOT/production-mtls/02-security/scripts/generate-pki.sh" \
    "$GENERATION"

MTLS_NAMESPACE="$LAB_NS" \
PKI_ROOT="$PKI_ROOT" \
EXPECTED_LEAF_DAYS="$LEAF_DAYS" \
  "$REPO_ROOT/production-mtls/02-security/scripts/inspect-generation.sh" \
    "$GENERATION"

printf '%s\n' "$GENERATION" > "$PKI_ROOT/generation-1.id"
chmod 600 "$PKI_ROOT/generation-1.id"
