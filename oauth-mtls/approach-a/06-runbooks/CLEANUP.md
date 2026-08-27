# Gracefully remove Approach A

This procedure permanently removes the disposable Kafka data, KRaft metadata,
Keycloak database, OAuth credentials, and Kubernetes Secrets in
`oauth-mtls-lab`. It does not delete the off-cluster PKI under
`~/.cfk-pki/oauth-mtls-lab`.

Do not run these commands against a namespace containing anything you intend
to keep.

## 1. Pin and inspect the target

```bash
export LAB_NS=oauth-mtls-lab
export CFK_NS=cfk-system
export CFK_RELEASE=confluent-operator
export CFK_CHART_VERSION=0.1718.10
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"

test "$LAB_NS" = oauth-mtls-lab
test "$(kubectl config current-context)" = \
  "$(cat "$PKI_ROOT/kube-context.id")"

kubectl -n "$LAB_NS" get \
  kafka,kraftcontroller,pod,pvc,service,secret,configmap
```

Record the live storage behavior before deletion:

```bash
kubectl get storageclass standard \
  -o custom-columns='NAME:.metadata.name,PROVISIONER:.provisioner,RECLAIM:.reclaimPolicy,BINDING:.volumeBindingMode'

kubectl -n "$LAB_NS" get pvc \
  -o custom-columns='PVC:.metadata.name,UID:.metadata.uid,PV:.spec.volumeName,STATUS:.status.phase'

for PV_NAME in $(kubectl -n "$LAB_NS" get pvc \
  -o jsonpath='{range .items[*]}{.spec.volumeName}{"\n"}{end}')
do
  test -n "$PV_NAME" || continue
  kubectl get pv "$PV_NAME" \
    -o custom-columns='PV:.metadata.name,RECLAIM:.spec.persistentVolumeReclaimPolicy,STATUS:.status.phase'
done
```

With reclaim policy `Delete`, removing a bound PVC normally removes the PV and
its dynamically provisioned backing storage. With `Retain`, the PV and backing
data remain for explicit review.

## 2. Type an explicit confirmation

```bash
printf 'Type DELETE-oauth-mtls-lab to continue: '
IFS= read -r CONFIRMATION
test "$CONFIRMATION" = DELETE-oauth-mtls-lab
```

Stop if that final command returns a nonzero exit code.

## 3. Remove the client and Kafka data plane

```bash
kubectl -n "$LAB_NS" delete pod oauth-client \
  --ignore-not-found --wait=true --timeout=5m

kubectl -n "$LAB_NS" delete \
  kafka.platform.confluent.io/kafka \
  --ignore-not-found --wait=true --timeout=30m
```

Verify Kafka is gone before deleting KRaft:

```bash
kubectl -n "$LAB_NS" get kafka.platform.confluent.io -o name
kubectl -n "$LAB_NS" get pod,pvc
```

Do not force-remove a finalizer. If Kafka remains, collect:

```bash
kubectl -n "$LAB_NS" describe kafka kafka
kubectl -n "$CFK_NS" logs -l app=confluent-operator \
  --all-containers --since=20m --prefix=true
kubectl -n "$LAB_NS" get events \
  --sort-by=.metadata.creationTimestamp | tail -50
```

## 4. Remove the KRaft control plane

```bash
kubectl -n "$LAB_NS" delete \
  kraftcontroller.platform.confluent.io/kraftcontroller \
  --ignore-not-found --wait=true --timeout=30m

REMAINING_CFK_RESOURCES=$(
  kubectl -n "$LAB_NS" get \
    kafka.platform.confluent.io,kraftcontroller.platform.confluent.io \
    -o name
)

test -z "$REMAINING_CFK_RESOURCES"
```

The empty-resource check must pass before proceeding.

## 5. Remove Keycloak and the namespace

Keycloak's PVC contains the imported realm and OAuth client secrets. Namespace
deletion removes the logical access to that data.

```bash
kubectl delete \
  -f oauth-mtls/shared/03-components/keycloak.yaml \
  --ignore-not-found --wait=true --timeout=10m

kubectl delete \
  -f oauth-mtls/shared/03-components/keycloak-realm.yaml \
  --ignore-not-found --wait=true --timeout=5m

kubectl -n "$LAB_NS" get pvc,secret,configmap

kubectl delete namespace "$LAB_NS" \
  --wait=true --timeout=30m
```

## 6. Remove only the lab from the operator watch list

The script derives the new list from the current Helm values and preserves all
other namespaces:

```bash
oauth-mtls/approach-a/01-operator/scripts/manage-watch-scope.sh remove

oauth-mtls/approach-a/01-operator/scripts/manage-watch-scope.sh show
```

Expected: `oauth-mtls-lab` is absent while `cfk-system`, `production-mtls`, and
any other pre-existing entries remain unchanged.

## 7. Inspect asynchronous storage cleanup

```bash
kubectl get namespace "$LAB_NS"
kubectl get pv
```

A retained or stuck PV must be handled according to its StorageClass,
provisioner, retention requirement, and organizational deletion procedure.
Do not manually remove a backing path merely because the namespace disappeared.

The off-cluster CA/private keys are deliberately not deleted by this runbook.
Retain them for audit or recovery, or remove them later through an explicitly
reviewed local-data disposal procedure.
