#!/usr/bin/env bash

set -Eeuo pipefail
IFS=$'\n\t'

LAB_NS=kafka-nginx-lab
INGRESS_NS=ingress-nginx
CFK_NS=cfk-system
CFK_RELEASE=confluent-operator
CFK_CHART_VERSION=0.1718.10
INGRESS_CHART_VERSION=4.15.1
EXPECTED_CONTEXT=${EXPECTED_CONTEXT:-docker-desktop}
HOST_PORTS=(80 9092 9093 9094 9095)
fail=0
warn=0

ok() {
  printf '   ok  %s\n' "$*"
}

bad() {
  printf '   !!  %s\n' "$*"
  fail=1
}

warning() {
  printf '   WARN  %s\n' "$*"
  warn=1
}

require_command() {
  if command -v "$1" >/dev/null 2>&1; then
    ok "$1 found"
  else
    bad "$1 is required"
  fi
}

printf '== required commands ==\n'
for command_name in kubectl helm jq lsof python3 curl nc; do
  require_command "$command_name"
done
[[ "$fail" == "0" ]] || {
  printf '\nPREFLIGHT FAILED - install the missing commands first.\n'
  exit 1
}

printf '== Kubernetes context and API ==\n'
CURRENT_CONTEXT=$(kubectl config current-context 2>/dev/null || true)
if [[ "$CURRENT_CONTEXT" == "$EXPECTED_CONTEXT" ]]; then
  ok "context=$CURRENT_CONTEXT"
else
  bad "context=${CURRENT_CONTEXT:-<none>}; expected $EXPECTED_CONTEXT"
fi

if kubectl get --raw=/readyz >/dev/null 2>&1; then
  ok "API server is ready"
else
  bad "API server is unreachable"
fi

SERVER_VERSION=$(kubectl version -o json 2>/dev/null | \
  jq -r '.serverVersion.gitVersion // "unknown"')
SERVER_MINOR=$(kubectl version -o json 2>/dev/null | \
  jq -r '.serverVersion.minor // "0"' | tr -cd '0-9')
ok "server version=$SERVER_VERSION"
if [[ -n "$SERVER_MINOR" ]] && (( SERVER_MINOR > 35 )); then
  warning "ingress-nginx 4.15.1 was tested only through Kubernetes 1.35; this cluster is $SERVER_VERSION"
fi

printf '== clean namespace and ingress-class names ==\n'
for namespace_name in "$LAB_NS" "$INGRESS_NS"; do
  if kubectl get namespace "$namespace_name" >/dev/null 2>&1; then
    bad "namespace $namespace_name already exists"
  else
    ok "namespace $namespace_name is available"
  fi
done

if kubectl get ingressclass nginx >/dev/null 2>&1; then
  bad "IngressClass nginx already exists; this lab expects to own that name"
else
  ok "IngressClass nginx is available"
fi

printf '== CFK operator and CRDs ==\n'
CFK_CHART=$(helm list -n "$CFK_NS" -o json 2>/dev/null | \
  jq -r --arg release "$CFK_RELEASE" \
  '.[] | select(.name == $release and .status == "deployed") | .chart')
if [[ "$CFK_CHART" == "confluent-for-kubernetes-$CFK_CHART_VERSION" ]]; then
  ok "$CFK_RELEASE chart=$CFK_CHART"
else
  bad "expected deployed $CFK_RELEASE chart confluent-for-kubernetes-$CFK_CHART_VERSION; found ${CFK_CHART:-<none>}"
fi

for crd_name in \
  kafkas.platform.confluent.io \
  kraftcontrollers.platform.confluent.io \
  controlcenters.platform.confluent.io \
  kafkatopics.platform.confluent.io; do
  if kubectl get crd "$crd_name" >/dev/null 2>&1; then
    ok "CRD $crd_name"
  else
    bad "missing CRD $crd_name"
  fi
done

if kubectl get storageclass standard >/dev/null 2>&1; then
  ok "StorageClass standard"
else
  bad "StorageClass standard is required by the manifests"
fi

printf '== host ports ==\n'
for host_port in "${HOST_PORTS[@]}"; do
  if lsof -nP -iTCP:"$host_port" -sTCP:LISTEN >/dev/null 2>&1; then
    bad "host TCP port $host_port is already in use"
  else
    ok "host TCP port $host_port is free"
  fi
done

printf '== capacity snapshot ==\n'
kubectl get nodes \
  -o custom-columns='NAME:.metadata.name,CPU:.status.allocatable.cpu,MEMORY:.status.allocatable.memory,STORAGE:.status.allocatable.ephemeral-storage'
warning "Control Center is optional and memory-heavy; allocate about 16 GiB or more to Docker Desktop for the full lab"

printf '== archived ingress-nginx chart ==\n'
warning "community ingress-nginx retired in March 2026; this pinned controller is for local learning only"
if helm show chart ingress-nginx \
  --repo https://kubernetes.github.io/ingress-nginx \
  --version "$INGRESS_CHART_VERSION" >/dev/null 2>&1; then
  ok "ingress-nginx chart $INGRESS_CHART_VERSION is downloadable"
else
  bad "cannot download ingress-nginx chart $INGRESS_CHART_VERSION"
fi

printf '\n'
if [[ "$fail" != "0" ]]; then
  printf 'PREFLIGHT FAILED - fix every !! item before deploying.\n'
  exit 1
fi

if [[ "$warn" != "0" ]]; then
  printf 'PREFLIGHT PASSED WITH WARNINGS - read the lab-only support notes in README.md.\n'
else
  printf 'PREFLIGHT PASSED\n'
fi
