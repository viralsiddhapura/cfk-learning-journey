#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

ACTION=${1:-show}
LAB_NS=kafka-nginx-lab
CFK_NS=cfk-system
CFK_RELEASE=confluent-operator
CFK_CHART_VERSION=0.1718.10
EXPECTED_CONTEXT=${EXPECTED_CONTEXT:-docker-desktop}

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

CURRENT_CONTEXT=$(kubectl config current-context) || \
  die "unable to read the current Kubernetes context"
note "current context=$CURRENT_CONTEXT"
[[ "$CURRENT_CONTEXT" == "$EXPECTED_CONTEXT" ]] || \
  die "expected context $EXPECTED_CONTEXT; no Helm operation was attempted"

RELEASE_JSON=$(helm list -n "$CFK_NS" -o json) || \
  die "unable to list Helm releases in $CFK_NS"

RELEASE_COUNT=$(jq -r --arg release "$CFK_RELEASE" \
  '[.[] | select(.name == $release)] | length' <<<"$RELEASE_JSON")
[[ "$RELEASE_COUNT" == "1" ]] || \
  die "expected one $CFK_RELEASE release in $CFK_NS; found $RELEASE_COUNT"

INSTALLED_CHART=$(jq -r --arg release "$CFK_RELEASE" \
  '.[] | select(.name == $release) | .chart' <<<"$RELEASE_JSON")
EXPECTED_CHART="confluent-for-kubernetes-$CFK_CHART_VERSION"
note "installed chart=$INSTALLED_CHART"
[[ "$INSTALLED_CHART" == "$EXPECTED_CHART" ]] || \
  die "expected $EXPECTED_CHART; this script never changes CFK versions"

RELEASE_STATUS=$(jq -r --arg release "$CFK_RELEASE" \
  '.[] | select(.name == $release) | .status' <<<"$RELEASE_JSON")
note "release status=$RELEASE_STATUS"
[[ "$RELEASE_STATUS" == "deployed" ]] || die "CFK release is not deployed"

CURRENT_VALUES=$(helm get values "$CFK_RELEASE" -n "$CFK_NS" -o json) || \
  die "unable to read current CFK values"
CURRENT_NAMESPACE_LIST=$(jq -c '.namespaceList // []' <<<"$CURRENT_VALUES") || \
  die "namespaceList is not valid JSON"

jq -e 'type == "array" and all(.[]; type == "string")' \
  <<<"$CURRENT_NAMESPACE_LIST" >/dev/null || \
  die "namespaceList must be an array of namespace strings"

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
    REMAINING_CRS=$(kubectl -n "$LAB_NS" get \
      kafka.platform.confluent.io,kraftcontroller.platform.confluent.io,controlcenter.platform.confluent.io,kafkatopic.platform.confluent.io \
      -o name 2>/dev/null || true)
    [[ -z "$REMAINING_CRS" ]] || \
      die "CFK resources remain in $LAB_NS: $REMAINING_CRS"
  fi

  UPDATED_NAMESPACE_LIST=$(jq -cn \
    --argjson current "$CURRENT_NAMESPACE_LIST" \
    --arg lab "$LAB_NS" \
    '$current | map(select(. != $lab)) | unique')
fi

note "requested namespaceList=$UPDATED_NAMESPACE_LIST"

if [[ "$CURRENT_NAMESPACE_LIST" == "$UPDATED_NAMESPACE_LIST" ]]; then
  printf 'RESULT: namespaceList already has the requested state.\n'
  exit 0
fi

ROLLBACK_FLAG=(--atomic)
if helm upgrade --help | grep -q -- '--rollback-on-failure'; then
  ROLLBACK_FLAG=(--rollback-on-failure)
fi

helm upgrade "$CFK_RELEASE" confluentinc/confluent-for-kubernetes \
  --namespace "$CFK_NS" \
  --version "$CFK_CHART_VERSION" \
  --reuse-values \
  --set namespaced=true \
  --set-json "namespaceList=$UPDATED_NAMESPACE_LIST" \
  "${ROLLBACK_FLAG[@]}" \
  --wait \
  --timeout 10m || die "CFK Helm upgrade failed and requested rollback"

kubectl -n "$CFK_NS" rollout status deployment/confluent-operator \
  --timeout=10m || die "operator rollout did not complete"

FINAL_VALUES=$(helm get values "$CFK_RELEASE" -n "$CFK_NS" -o json) || \
  die "unable to read final CFK values"
FINAL_NAMESPACE_LIST=$(jq -c '.namespaceList // []' <<<"$FINAL_VALUES")
note "final namespaceList=$FINAL_NAMESPACE_LIST"

if [[ "$ACTION" == "add" ]]; then
  jq -e --arg lab "$LAB_NS" '(.namespaceList // []) | index($lab) != null' \
    <<<"$FINAL_VALUES" >/dev/null || die "$LAB_NS is absent after upgrade"
else
  jq -e --arg lab "$LAB_NS" '(.namespaceList // []) | index($lab) == null' \
    <<<"$FINAL_VALUES" >/dev/null || die "$LAB_NS remains after upgrade"
fi

printf 'RESULT: watch-scope action %s completed successfully.\n' "$ACTION"
