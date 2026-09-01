#!/usr/bin/env bash
# Verifies the machine can host this lab BEFORE anything is deployed.
set -uo pipefail
NS=kafka-lb-lab
PORTS=(9092 9093 9094 9095 8081)
fail=0

echo "== kube context =="
ctx=$(kubectl config current-context 2>/dev/null)
echo "   current: ${ctx:-<none>}"
[[ "$ctx" == "docker-desktop" ]] || { echo "   !! expected docker-desktop; run: kubectl config use-context docker-desktop"; fail=1; }

echo "== api server reachable =="
if kubectl get --raw='/readyz' >/dev/null 2>&1; then echo "   ok"; else echo "   !! unreachable"; fail=1; fi

echo "== namespace $NS is free =="
if kubectl get ns "$NS" >/dev/null 2>&1; then echo "   !! $NS already exists"; fail=1; else echo "   ok"; fi

echo "== host ports free (LoadBalancers bind 127.0.0.1) =="
for p in "${PORTS[@]}"; do
  if lsof -nP -iTCP:"$p" -sTCP:LISTEN >/dev/null 2>&1; then
    echo "   !! port $p IN USE"; fail=1
  else
    echo "   ok  port $p"
  fi
done

echo "== LoadBalancer support (must not stay <pending>) =="
kubectl create ns lb-preflight >/dev/null 2>&1
kubectl -n lb-preflight create deployment p --image=nginx --port=80 >/dev/null 2>&1
kubectl -n lb-preflight expose deployment p --type=LoadBalancer --port=18099 --target-port=80 --name=p >/dev/null 2>&1
for _ in $(seq 1 15); do
  sleep 2
  ip=$(kubectl -n lb-preflight get svc p -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null)
  [[ -n "$ip" ]] && break
done
if [[ -n "${ip:-}" ]]; then echo "   ok  LoadBalancer got $ip"; else echo "   !! LoadBalancer stayed <pending>"; fail=1; fi
kubectl delete ns lb-preflight --wait=false >/dev/null 2>&1

echo
[[ $fail -eq 0 ]] && echo "PREFLIGHT PASSED" || echo "PREFLIGHT FAILED - fix the !! items above"
exit $fail
