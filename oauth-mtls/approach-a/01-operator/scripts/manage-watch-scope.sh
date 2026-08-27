#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

ACTION=${1:-show}
LAB_NS=${LAB_NS:-oauth-mtls-lab}
CFK_NS=${CFK_NS:-cfk-system}
CFK_RELEASE=${CFK_RELEASE:-confluent-operator}
CFK_CHART_VERSION=${CFK_CHART_VERSION:-0.1718.10}
PKI_ROOT=${PKI_ROOT:-"$HOME/.cfk-pki/$LAB_NS"}
CONTEXT_FILE="$PKI_ROOT/kube-context.id"

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

note() {
  printf 'CHECK: %s\n' "$*"
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

case "$ACTION" in
  add|remove|show) ;;
  *) die "usage: $0 <add|remove|show>" ;;
esac

require_command helm
require_command jq
require_command kubectl

[[ "$LAB_NS" == "oauth-mtls-lab" ]] || \
  die "LAB_NS must be oauth-mtls-lab, got: $LAB_NS"
[[ "$CFK_NS" == "cfk-system" ]] || \
  die "CFK_NS must be cfk-system, got: $CFK_NS"
[[ -s "$CONTEXT_FILE" ]] || \
  die "context pin is missing or empty: $CONTEXT_FILE"

EXPECTED_CONTEXT=$(<"$CONTEXT_FILE")
CURRENT_CONTEXT=$(kubectl config current-context) || \
  die "unable to read the current Kubernetes context"

note "saved context=$EXPECTED_CONTEXT"
note "current context=$CURRENT_CONTEXT"
[[ "$CURRENT_CONTEXT" == "$EXPECTED_CONTEXT" ]] || \
  die "kubectl context changed; no Helm operation was attempted"

RELEASE_JSON=$(helm list -n "$CFK_NS" -o json) || \
  die "unable to list Helm releases in $CFK_NS"

RELEASE_COUNT=$(jq -r --arg release "$CFK_RELEASE" \
  '[.[] | select(.name == $release)] | length' <<<"$RELEASE_JSON")
[[ "$RELEASE_COUNT" == "1" ]] || \
  die "expected exactly one Helm release named $CFK_RELEASE in $CFK_NS; found $RELEASE_COUNT"

INSTALLED_CHART=$(jq -r --arg release "$CFK_RELEASE" \
  '.[] | select(.name == $release) | .chart' <<<"$RELEASE_JSON")
EXPECTED_CHART="confluent-for-kubernetes-$CFK_CHART_VERSION"

note "installed chart=$INSTALLED_CHART"
note "expected chart=$EXPECTED_CHART"
[[ "$INSTALLED_CHART" == "$EXPECTED_CHART" ]] || \
  die "installed chart/version differs; this script never upgrades CFK versions"

RELEASE_STATUS=$(jq -r --arg release "$CFK_RELEASE" \
  '.[] | select(.name == $release) | .status' <<<"$RELEASE_JSON")
note "Helm release status=$RELEASE_STATUS"
[[ "$RELEASE_STATUS" == "deployed" ]] || \
  die "Helm release is not deployed"

DEPLOYMENT_REPLICAS=$(kubectl -n "$CFK_NS" get deployment confluent-operator \
  -o jsonpath='{.spec.replicas}') || \
  die "unable to read the confluent-operator Deployment"
note "operator replicas=$DEPLOYMENT_REPLICAS"
[[ "$DEPLOYMENT_REPLICAS" == "2" ]] || \
  die "expected the existing two-replica operator; inspect before proceeding"

CURRENT_VALUES=$(helm get values "$CFK_RELEASE" -n "$CFK_NS" -o json) || \
  die "unable to read the current Helm values"
CURRENT_NAMESPACE_LIST=$(jq -c '.namespaceList // []' <<<"$CURRENT_VALUES") || \
  die "namespaceList is not valid JSON"

if ! jq -e 'type == "array" and all(.[]; type == "string")' \
  <<<"$CURRENT_NAMESPACE_LIST" >/dev/null; then
  die "namespaceList must be an array of namespace strings"
fi

note "current namespaceList=$CURRENT_NAMESPACE_LIST"

if [[ "$ACTION" == "show" ]]; then
  if jq -e --arg lab "$LAB_NS" 'index($lab) != null' \
    <<<"$CURRENT_NAMESPACE_LIST" >/dev/null; then
    printf 'RESULT: %s is watched by %s.\n' "$LAB_NS" "$CFK_RELEASE"
  else
    printf 'RESULT: %s is not watched by %s.\n' "$LAB_NS" "$CFK_RELEASE"
  fi
  exit 0
fi

if [[ "$ACTION" == "add" ]]; then
  kubectl get namespace "$LAB_NS" >/dev/null || \
    die "namespace $LAB_NS must exist before widening operator scope"

  UPDATED_NAMESPACE_LIST=$(jq -cn \
    --argjson current "$CURRENT_NAMESPACE_LIST" \
    --arg lab "$LAB_NS" \
    '$current + [$lab] | unique')
else
  if kubectl get namespace "$LAB_NS" >/dev/null 2>&1; then
    REMAINING_CR=$(kubectl -n "$LAB_NS" get \
      kafka.platform.confluent.io,kraftcontroller.platform.confluent.io \
      -o name 2>/dev/null || true)
    [[ -z "$REMAINING_CR" ]] || \
      die "CFK custom resources still remain in $LAB_NS: $REMAINING_CR"
  fi

  UPDATED_NAMESPACE_LIST=$(jq -cn \
    --argjson current "$CURRENT_NAMESPACE_LIST" \
    --arg lab "$LAB_NS" \
    '$current | map(select(. != $lab)) | unique')
fi

note "requested namespaceList=$UPDATED_NAMESPACE_LIST"

if [[ "$CURRENT_NAMESPACE_LIST" == "$UPDATED_NAMESPACE_LIST" ]]; then
  printf 'RESULT: namespaceList already has the requested state; no Helm upgrade was required.\n'
else
  helm upgrade "$CFK_RELEASE" confluentinc/confluent-for-kubernetes \
    --namespace "$CFK_NS" \
    --version "$CFK_CHART_VERSION" \
    --reuse-values \
    --set namespaced=true \
    --set-json "namespaceList=$UPDATED_NAMESPACE_LIST" \
    --atomic \
    --wait \
    --timeout 10m || \
    die "Helm upgrade failed; --atomic requested rollback"
fi

kubectl -n "$CFK_NS" rollout status deployment/confluent-operator \
  --timeout=10m || die "operator Deployment did not complete its rollout"

FINAL_VALUES=$(helm get values "$CFK_RELEASE" -n "$CFK_NS" -o json) || \
  die "unable to read final Helm values"
FINAL_NAMESPACE_LIST=$(jq -c '.namespaceList // []' <<<"$FINAL_VALUES")
note "final namespaceList=$FINAL_NAMESPACE_LIST"

if [[ "$ACTION" == "add" ]]; then
  jq -e --arg lab "$LAB_NS" '(.namespaceList // []) | index($lab) != null' \
    <<<"$FINAL_VALUES" >/dev/null || \
    die "$LAB_NS is absent after the Helm upgrade"
else
  jq -e --arg lab "$LAB_NS" '(.namespaceList // []) | index($lab) == null' \
    <<<"$FINAL_VALUES" >/dev/null || \
    die "$LAB_NS remains after the Helm upgrade"
fi

printf 'RESULT: operator watch-scope action %s completed successfully.\n' "$ACTION"
