#!/usr/bin/env bash
# Removes everything this lab created. The shared CFK operator is left running,
# but you may drop kafka-lb-lab from its watch list afterwards (see note below).
set -uo pipefail
NS=kafka-lb-lab
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# ---------------------------------------------------------------------------
# IMPORTANT: kubectl's -f flag takes a COMMA-SEPARATED list of files, so it
# splits its argument on ",". An absolute path containing a comma - such as
#   /Users/.../OneDrive-PsyncopateTechnologies,Inc/...
# - is silently read as TWO bogus paths and every delete fails with
#   "the path ... does not exist".
# Quoting does not help; kubectl does the splitting, not the shell.
# Fix: cd into the lab root and pass only RELATIVE paths to -f.
# ---------------------------------------------------------------------------
cd "$HERE" || { echo "FATAL: cannot cd to $HERE"; exit 1; }
case "$PWD" in
  *,*) echo "NOTE: cwd contains a comma - using relative -f paths (this is handled)." ;;
esac

echo "== 1/6 deleting topics =="
kubectl delete -f 05-validation/topic.yaml --ignore-not-found --timeout=90s

echo "== 2/6 deleting CP components (operator finalizers run here) =="
kubectl delete -f 03-platform/schemaregistry.yaml  --ignore-not-found --timeout=180s
kubectl delete -f 03-platform/kafka.yaml           --ignore-not-found --timeout=300s
kubectl delete -f 03-platform/kraftcontroller.yaml --ignore-not-found --timeout=300s

echo "== 3/6 waiting for pods to drain (releases the PVC finalizers) =="
for _ in $(seq 1 60); do
  n=$(kubectl get pods -n "$NS" --no-headers 2>/dev/null | wc -l | tr -d ' ')
  [ "$n" = "0" ] && break
  sleep 5
done
kubectl get pods -n "$NS" 2>&1 | tail -3

echo "== 4/6 deleting LoadBalancer services =="
kubectl delete -f 04-external-access/ --ignore-not-found

echo "== 5/6 deleting PVCs (CFK does not remove them) =="
kubectl delete pvc --all -n "$NS" --ignore-not-found --timeout=120s

echo "== 6/6 deleting namespace =="
kubectl delete ns "$NS" --ignore-not-found --timeout=180s

echo
if kubectl get ns "$NS" >/dev/null 2>&1; then
  echo "Namespace still present. Check what is holding it:"
  kubectl get ns "$NS" -o jsonpath='{range .status.conditions[*]}{.type}={.status} :: {.message}{"\n"}{end}'
  echo
  echo "A <pending> LoadBalancer keeps a load-balancer-cleanup finalizer and will"
  echo "block deletion. Clear it with:"
  echo "  kubectl patch svc <svc> -n $NS --type=json -p '[{\"op\":\"remove\",\"path\":\"/metadata/finalizers\"}]'"
else
  echo "TEARDOWN COMPLETE - namespace $NS is gone."
fi

cat <<'NOTE'

Order matters: CRs BEFORE the namespace. CFK puts finalizers on
Kafka/KRaftController/SchemaRegistry; deleting the namespace while those
finalizers cannot run leaves it in Terminating forever.

Optional: remove kafka-lb-lab from 02-operator/operator-values.yaml and re-run
the helm upgrade from step 2 to shrink the operator watch list back.
NOTE
