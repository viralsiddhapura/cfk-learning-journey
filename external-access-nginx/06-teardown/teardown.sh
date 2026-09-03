#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

LAB_NS=kafka-nginx-lab
INGRESS_NS=ingress-nginx
INGRESS_RELEASE=ingress-nginx
EXPECTED_CONTEXT=${EXPECTED_CONTEXT:-docker-desktop}
LAB_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

CURRENT_CONTEXT=$(kubectl config current-context)
if [[ "$CURRENT_CONTEXT" != "$EXPECTED_CONTEXT" ]]; then
  printf 'ERROR: current context is %s; expected %s. Nothing was deleted.\n' \
    "$CURRENT_CONTEXT" "$EXPECTED_CONTEXT" >&2
  exit 1
fi

# kubectl -f treats commas as list separators. The repository's absolute path
# contains a comma, so always work from the lab root and use relative paths.
cd "$LAB_ROOT"

printf '== 1/9 delete the validation topic ==\n'
kubectl delete -f 05-validation/topic.yaml \
  --ignore-not-found --timeout=2m

printf '== 2/9 delete the Control Center HTTP route and CR ==\n'
kubectl delete -f 04-ingress-nginx/controlcenter-ingress.yaml \
  --ignore-not-found --timeout=2m
kubectl delete -f 03-platform/controlcenter.yaml \
  --ignore-not-found --timeout=5m

printf '== 3/9 delete the NGINX controller release ==\n'
if helm status "$INGRESS_RELEASE" -n "$INGRESS_NS" >/dev/null 2>&1; then
  if ! helm uninstall "$INGRESS_RELEASE" -n "$INGRESS_NS" \
    --wait --timeout 5m; then
    printf '\nERROR: the ingress release did not finish uninstalling. Service finalizers:\n' >&2
    kubectl get services -n "$INGRESS_NS" \
      -o custom-columns='NAME:.metadata.name,DELETING:.metadata.deletionTimestamp,FINALIZERS:.metadata.finalizers' \
      2>/dev/null || true
    exit 1
  fi
else
  printf 'release %s/%s is already absent\n' "$INGRESS_NS" "$INGRESS_RELEASE"
fi

printf '== 4/9 delete the bootstrap Service ==\n'
kubectl delete -f 04-ingress-nginx/kafka-bootstrap-service.yaml \
  --ignore-not-found --timeout=2m

printf '== 5/9 delete Kafka, then the KRaft quorum ==\n'
kubectl delete -f 03-platform/kafka.yaml \
  --ignore-not-found --timeout=8m
kubectl delete -f 03-platform/kraftcontroller.yaml \
  --ignore-not-found --timeout=8m

printf '== 6/9 wait for application pods to release their PVCs ==\n'
for _ in $(seq 1 60); do
  if ! kubectl get namespace "$LAB_NS" >/dev/null 2>&1; then
    break
  fi
  POD_COUNT=$(kubectl get pods -n "$LAB_NS" --no-headers 2>/dev/null | \
    wc -l | tr -d ' ')
  [[ "$POD_COUNT" == "0" ]] && break
  sleep 5
done
kubectl get pods -n "$LAB_NS" 2>/dev/null || true

printf '== 7/9 delete retained PVCs and namespaces ==\n'
kubectl delete pvc --all -n "$LAB_NS" \
  --ignore-not-found --timeout=3m
kubectl delete namespace "$LAB_NS" \
  --ignore-not-found --timeout=3m

if ! kubectl delete namespace "$INGRESS_NS" \
  --ignore-not-found --timeout=3m; then
  printf '\nERROR: %s did not finish deleting. Inspect Service finalizers:\n' \
    "$INGRESS_NS" >&2
  kubectl get services -n "$INGRESS_NS" \
    -o custom-columns='NAME:.metadata.name,DELETING:.metadata.deletionTimestamp,FINALIZERS:.metadata.finalizers' \
    2>/dev/null || true
  exit 1
fi

printf '== 8/9 remove only this lab from the CFK watch list ==\n'
./02-operator/manage-watch-scope.sh remove

printf '== 9/9 verify absence ==\n'
for namespace_name in "$LAB_NS" "$INGRESS_NS"; do
  if kubectl get namespace "$namespace_name" >/dev/null 2>&1; then
    printf 'ERROR: namespace %s still exists\n' "$namespace_name" >&2
    exit 1
  fi
done

printf '\nTEARDOWN COMPLETE - both lab namespaces and the operator watch entry are gone.\n'
