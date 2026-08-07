# Gracefully retire the old `production` namespace

This runbook shuts down the existing CFK deployment in dependency order and
then deletes its namespace. It is tailored to the live environment audited on
2026-08-05:

```text
Kubernetes context: docker-desktop
CFK namespace:      cfk-system
CFK version:        3.3.0
Old namespace:      production
New namespace:      production-mtls
StorageClass:       production-retain (Retain)
```

The live inventory contained `sample-datagen-source`, `sample-users`, Connect,
Control Center, Schema Registry, three Kafka brokers, and three KRaft
controllers.

> **Destructive boundary:** Graceful means CFK is allowed to reconcile and
> finish its finalizers. It does not mean the data is preserved. Stop every
> producer and consumer and complete any required backup or migration before
> continuing. Do not run the optional volume-purge section unless permanent
> deletion of Kafka records, KRaft metadata, connector offsets, and Control
> Center data is intended.

Run commands from the repository root. Use a dedicated Bash shell so the
fail-fast settings and arrays behave consistently:

```bash
cd "/Users/viralsiddhapura/Library/CloudStorage/OneDrive-PsyncopateTechnologies,Inc/cfk-basics-learning/cfk-learning-journey"
bash
set -Eeuo pipefail
```

Do not name a shell variable `path` when using zsh on macOS. It is tied to
`PATH` and can cause later commands to report `command not found`. This runbook
uses `backing_path` instead.

## 1. Pin the target and capture evidence

```bash
export EXPECTED_CONTEXT=docker-desktop
export OLD_NS=production
export NEW_NS=production-mtls
export OPERATOR_NS=cfk-system
export CFK_RELEASE=confluent-operator
export CFK_CHART_VERSION=0.1718.10
export RETIRE_DIR="$HOME/.cfk-retirement/${OLD_NS}-$(date -u +%Y%m%dT%H%M%SZ)"
export OLD_VOLUME_MAP="$RETIRE_DIR/old-volumes.tsv"

umask 077
mkdir -p "$RETIRE_DIR"

test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT" || {
  echo 'STOP: kubectl is using the wrong context.' >&2
  exit 1
}

kubectl get namespace "$OLD_NS"
kubectl -n "$OPERATOR_NS" rollout status \
  deployment/confluent-operator --timeout=5m
helm status "$CFK_RELEASE" -n "$OPERATOR_NS"
```

Save an inventory. This is troubleshooting evidence, not a Kafka backup:

```bash
kubectl -n "$OLD_NS" get confluent -o yaml \
  > "$RETIRE_DIR/confluent-resources.yaml"

kubectl -n "$OLD_NS" get all,pvc,networkpolicy -o wide \
  > "$RETIRE_DIR/kubernetes-inventory.txt"

kubectl -n "$OLD_NS" get secret \
  -o custom-columns='NAME:.metadata.name,TYPE:.type,CREATED:.metadata.creationTimestamp' \
  > "$RETIRE_DIR/secret-metadata.txt"

helm get values "$CFK_RELEASE" -n "$OPERATOR_NS" -o yaml \
  > "$RETIRE_DIR/operator-values.yaml"
```

Prove that the live CFK resource list still matches the audited list:

```bash
printf '%s\n' \
  connector.platform.confluent.io/sample-datagen-source \
  connect.platform.confluent.io/connect \
  controlcenter.platform.confluent.io/controlcenter \
  kafka.platform.confluent.io/kafka \
  kafkatopic.platform.confluent.io/sample-users \
  kraftcontroller.platform.confluent.io/kraftcontroller \
  schemaregistry.platform.confluent.io/schemaregistry \
  | sort > "$RETIRE_DIR/expected-crs.txt"

kubectl -n "$OLD_NS" get confluent -o name | sort \
  > "$RETIRE_DIR/actual-crs.txt"

diff -u "$RETIRE_DIR/expected-crs.txt" "$RETIRE_DIR/actual-crs.txt" || {
  echo 'STOP: the live CFK resource set changed; review it first.' >&2
  exit 1
}
```

## 2. Record every old PVC and PV

This map is the safety boundary for the optional volume purge:

```bash
export CAPTURED_PVC_LIST="$RETIRE_DIR/captured-pvcs.txt"
export CURRENT_PVC_LIST="$RETIRE_DIR/current-pvcs-before-delete.txt"

if ! pvc_resources=$(kubectl -n "$OLD_NS" get pvc -o name); then
  echo 'STOP: unable to list the old PVCs.' >&2
  exit 1
fi

printf '%s\n' "$pvc_resources" | awk 'NF' | sort -u \
  > "$CAPTURED_PVC_LIST"

[ "$(wc -l < "$CAPTURED_PVC_LIST" | tr -d '[:space:]')" = 7 ] || {
  echo 'STOP: expected exactly seven unique old PVCs.' >&2
  cat "$CAPTURED_PVC_LIST" >&2
  exit 1
}

printf 'PVC\tPVC_UID\tPV\tPV_UID\tCLASS\tRECLAIM\tNODE\tBACKING_PATH\n' \
  > "$OLD_VOLUME_MAP"

while IFS= read -r pvc_resource
do
  [ -n "$pvc_resource" ] || continue
  pvc=${pvc_resource#persistentvolumeclaim/}
  pvc_uid=$(kubectl -n "$OLD_NS" get pvc "$pvc" \
    -o jsonpath='{.metadata.uid}')
  phase=$(kubectl -n "$OLD_NS" get pvc "$pvc" \
    -o jsonpath='{.status.phase}')
  pv=$(kubectl -n "$OLD_NS" get pvc "$pvc" \
    -o jsonpath='{.spec.volumeName}')

  [ "$phase" = Bound ] && [ -n "$pv" ] || {
    echo "STOP: $pvc is not Bound to a PV." >&2
    exit 1
  }

  pv_uid=$(kubectl get pv "$pv" -o jsonpath='{.metadata.uid}')
  storage_class=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.storageClassName}')
  reclaim=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.persistentVolumeReclaimPolicy}')
  provisioner=$(kubectl get pv "$pv" \
    -o jsonpath='{.metadata.annotations.pv\.kubernetes\.io/provisioned-by}')
  claim_namespace=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.claimRef.namespace}')
  claim_name=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.claimRef.name}')
  node=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.nodeAffinity.required.nodeSelectorTerms[0].matchExpressions[0].values[0]}')
  backing_path=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.hostPath.path}')

  [ "$claim_namespace" = "$OLD_NS" ] &&
  [ "$claim_name" = "$pvc" ] &&
  [ "$storage_class" = production-retain ] &&
  [ "$reclaim" = Retain ] &&
  [ "$provisioner" = rancher.io/local-path ] &&
  [ -n "$node" ] &&
  [ -n "$backing_path" ] || {
    echo "STOP: identity, storage, or policy check failed for $pv." >&2
    exit 1
  }

  printf '%s\n' "$backing_path" |
    grep -Eq '^/var/local-path-provisioner/pvc-[A-Za-z0-9-]+_production_data0-[A-Za-z0-9-]+$' || {
      echo "STOP: unexpected backing path for $pv: $backing_path" >&2
      exit 1
    }

  docker inspect "$node" >/dev/null

  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$pvc" "$pvc_uid" "$pv" "$pv_uid" "$storage_class" "$reclaim" \
    "$node" "$backing_path" >> "$OLD_VOLUME_MAP"
done < "$CAPTURED_PVC_LIST"

[ "$(tail -n +2 "$OLD_VOLUME_MAP" | cut -f1 | sort -u | wc -l | tr -d '[:space:]')" = 7 ] || {
  echo 'STOP: the volume map does not contain seven unique PVC rows.' >&2
  exit 1
}

if ! current_pvc_resources=$(kubectl -n "$OLD_NS" get pvc -o name); then
  echo 'STOP: unable to re-query the old PVCs.' >&2
  exit 1
fi

printf '%s\n' "$current_pvc_resources" | awk 'NF' | sort -u \
  > "$CURRENT_PVC_LIST"

diff -u "$CAPTURED_PVC_LIST" "$CURRENT_PVC_LIST" || {
  echo 'STOP: the PVC set changed while it was being recorded.' >&2
  exit 1
}

column -t -s $'\t' "$OLD_VOLUME_MAP"
```

The guarded block requires seven unique data rows and a stable second API
query. It stops if the map is incomplete or identifies any claim outside
`production`.

## 3. Stop traffic and confirm retirement

Stop producers and consumers that run outside Kubernetes. Deleting the
Connector below stops the in-cluster Datagen producer.

```bash
printf 'Type DELETE-production to retire the old CFK deployment: '
IFS= read -r confirmation

[ "$confirmation" = DELETE-production ] || {
  echo 'Aborted.'
  exit 1
}
```

Keep the CFK operator running and watching `production` throughout the next
section. Do not set `block-reconcile`, delete StatefulSets directly, uninstall
CFK, use `--force`, or manually remove finalizers.

## 4. Delete through CFK in dependency order

Delete application resources first:

```bash
kubectl -n "$OLD_NS" delete connector.platform.confluent.io \
  sample-datagen-source --wait=true --timeout=10m

kubectl -n "$OLD_NS" delete kafkatopic.platform.confluent.io \
  sample-users --wait=true --timeout=10m
```

Delete the components that depend on Kafka:

```bash
kubectl -n "$OLD_NS" delete controlcenter.platform.confluent.io \
  controlcenter --wait=true --timeout=15m

kubectl -n "$OLD_NS" delete connect.platform.confluent.io \
  connect --wait=true --timeout=15m

kubectl -n "$OLD_NS" delete schemaregistry.platform.confluent.io \
  schemaregistry --wait=true --timeout=15m
```

Delete Kafka, followed by KRaft last:

```bash
kubectl -n "$OLD_NS" delete kafka.platform.confluent.io \
  kafka --wait=true --timeout=30m

kubectl -n "$OLD_NS" delete kraftcontroller.platform.confluent.io \
  kraftcontroller --wait=true --timeout=30m

kubectl -n "$OLD_NS" delete pod sasl-tls-check --ignore-not-found
```

Require a clean CFK state before touching storage or operator scope:

```bash
if ! remaining_crs=$(kubectl -n "$OLD_NS" get confluent -o name); then
  echo 'STOP: unable to query the remaining CFK resources.' >&2
  exit 1
fi

[ -z "$remaining_crs" ] || {
  echo 'STOP: one or more CFK resources remain.' >&2
  printf '%s\n' "$remaining_crs" >&2
  exit 1
}

if ! remaining_statefulsets=$(kubectl -n "$OLD_NS" get statefulset \
  -l confluent-platform=true -o name); then
  echo 'STOP: unable to query the remaining CFK StatefulSets.' >&2
  exit 1
fi

[ -z "$remaining_statefulsets" ] || {
  echo 'STOP: one or more CFK StatefulSets remain.' >&2
  printf '%s\n' "$remaining_statefulsets" >&2
  exit 1
}

if ! remaining_pods=$(kubectl -n "$OLD_NS" get pod \
  -l confluent-platform=true -o name); then
  echo 'STOP: unable to query the remaining Confluent component Pods.' >&2
  exit 1
fi

[ -z "$remaining_pods" ] || {
  echo 'STOP: one or more Confluent component Pods remain.' >&2
  printf '%s\n' "$remaining_pods" >&2
  exit 1
}

kubectl -n "$OPERATOR_NS" rollout status \
  deployment/confluent-operator --timeout=5m
```

If a CR remains in `Terminating`, stop and inspect it:

```bash
kubectl -n "$OLD_NS" get confluent
kubectl -n "$OLD_NS" get events --sort-by=.metadata.creationTimestamp
kubectl -n "$OPERATOR_NS" logs deployment/confluent-operator \
  -c confluent-operator --since=20m
```

Do not bypass a stuck finalizer until its actual cause is understood.

## 5. Choose whether to retain or purge the old volumes

The safe default is **Retain**. If you do nothing in this section, namespace
deletion removes the PVC objects but leaves the seven PVs and their backing
data in `Released` state for recovery.

To permanently purge the old data, type the second confirmation and run the
guarded block. It revalidates every recorded UID and patches only those old
PVs—not the shared StorageClass—to `Delete`:

```bash
printf 'Type PURGE-production-VOLUMES to permanently destroy old storage, or press Enter to retain it: '
IFS= read -r volume_confirmation

if [ "$volume_confirmation" = PURGE-production-VOLUMES ]; then
  while IFS=$'\t' read -r \
    pvc pvc_uid pv pv_uid storage_class reclaim node backing_path
  do
    [ "$pvc" = PVC ] && continue

    [ "$(kubectl -n "$OLD_NS" get pvc "$pvc" \
      -o jsonpath='{.metadata.uid}')" = "$pvc_uid" ] || exit 1
    [ "$(kubectl get pv "$pv" \
      -o jsonpath='{.metadata.uid}')" = "$pv_uid" ] || exit 1
    [ "$(kubectl get pv "$pv" \
      -o jsonpath='{.spec.claimRef.namespace}')" = "$OLD_NS" ] || exit 1
    [ "$(kubectl get pv "$pv" \
      -o jsonpath='{.spec.claimRef.name}')" = "$pvc" ] || exit 1
    [ "$(kubectl get pv "$pv" \
      -o jsonpath='{.spec.storageClassName}')" = production-retain ] || exit 1
    [ "$(kubectl get pv "$pv" \
      -o jsonpath='{.spec.persistentVolumeReclaimPolicy}')" = Retain ] || exit 1
    [ "$(kubectl get pv "$pv" \
      -o jsonpath='{.metadata.annotations.pv\.kubernetes\.io/provisioned-by}')" = \
      rancher.io/local-path ] || exit 1

    printf '%s\n' "$backing_path" |
      grep -Eq '^/var/local-path-provisioner/pvc-[A-Za-z0-9-]+_production_data0-[A-Za-z0-9-]+$' || exit 1
    docker inspect "$node" >/dev/null
  done < "$OLD_VOLUME_MAP"

  while IFS=$'\t' read -r \
    pvc pvc_uid pv pv_uid storage_class reclaim node backing_path
  do
    [ "$pvc" = PVC ] && continue
    kubectl patch pv "$pv" --type=merge \
      -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}'
  done < "$OLD_VOLUME_MAP"
else
  echo 'Old PVs will be retained after namespace deletion.'
fi
```

Do not delete `production-retain`. The new environment reuses it.

## 6. Create the new namespace and move operator scope

Create the destination before removing the operator's access to the old
namespace:

```bash
kubectl apply -f production-mtls/00-platform/namespace.yaml
```

`production-mtls/01-operator/values.yaml` contains only `cfk-system` and
`production-mtls`. Preserve the installed CFK version and existing custom Helm
values while changing the namespace list:

```bash
helm repo add confluentinc https://packages.confluent.io/helm
helm repo update

helm upgrade "$CFK_RELEASE" \
  confluentinc/confluent-for-kubernetes \
  --kube-context "$EXPECTED_CONTEXT" \
  --namespace "$OPERATOR_NS" \
  --reuse-values \
  --version "$CFK_CHART_VERSION" \
  --atomic \
  --wait \
  --timeout=10m \
  -f production-mtls/01-operator/values.yaml

kubectl -n "$OPERATOR_NS" rollout status \
  deployment/confluent-operator --timeout=10m

kubectl auth can-i \
  --as=system:serviceaccount:cfk-system:confluent-for-kubernetes \
  --namespace="$NEW_NS" \
  create statefulsets.apps
```

The authorization check must return `yes`. At this point all old CFK CRs are
gone, so the operator no longer needs access to `production`.

## 7. Delete the old namespace

```bash
kubectl delete namespace "$OLD_NS" --wait=true --timeout=20m

if namespace_check=$(kubectl get namespace "$OLD_NS" -o name 2>&1); then
  echo 'STOP: production namespace still exists.' >&2
  exit 1
elif ! printf '%s\n' "$namespace_check" | grep -q 'NotFound'; then
  echo 'STOP: unable to verify namespace deletion.' >&2
  printf '%s\n' "$namespace_check" >&2
  exit 1
fi
```

Verify the new namespace, operator, CRDs, and shared StorageClass remain:

```bash
kubectl get namespace "$NEW_NS"
kubectl -n "$OPERATOR_NS" get deployment,pod
kubectl get crd kafkas.platform.confluent.io
kubectl get crd kraftcontrollers.platform.confluent.io
kubectl get storageclass production-retain
```

Persist the verified context for the certificate scripts, then continue at
Phase C of the mTLS runbook:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
mkdir -p "$PKI_ROOT"
chmod 700 "$PKI_ROOT"
printf '%s\n' "$EXPECTED_CONTEXT" > "$PKI_ROOT/kube-context.id"
chmod 600 "$PKI_ROOT/kube-context.id"
```

## 8. Verify the selected storage outcome

Verify exactly one outcome: retained PVs must be `Released` with `Retain`,
while a selected permanent purge must remove both each PV and its local backing
path:

```bash
if [ "${volume_confirmation:-}" = PURGE-production-VOLUMES ]; then
  while IFS=$'\t' read -r \
    pvc pvc_uid pv pv_uid storage_class reclaim node backing_path
  do
    [ "$pvc" = PVC ] && continue

    if pv_check=$(kubectl get pv "$pv" -o name 2>&1); then
      kubectl wait --for=delete "pv/$pv" --timeout=10m
    elif ! printf '%s\n' "$pv_check" | grep -q 'NotFound'; then
      echo "STOP: unable to verify deletion of PV $pv." >&2
      printf '%s\n' "$pv_check" >&2
      exit 1
    fi

    docker exec "$node" sh -c 'test ! -e "$1"' sh "$backing_path" || {
      echo "STOP: backing data still exists at $node:$backing_path" >&2
      exit 1
    }
  done < "$OLD_VOLUME_MAP"
else
  while IFS=$'\t' read -r \
    pvc pvc_uid pv pv_uid storage_class reclaim node backing_path
  do
    [ "$pvc" = PVC ] && continue

    if ! current_phase=$(kubectl get pv "$pv" \
      -o jsonpath='{.status.phase}'); then
      echo "STOP: retained PV $pv cannot be queried." >&2
      exit 1
    fi
    if ! current_policy=$(kubectl get pv "$pv" \
      -o jsonpath='{.spec.persistentVolumeReclaimPolicy}'); then
      echo "STOP: reclaim policy for retained PV $pv cannot be queried." >&2
      exit 1
    fi

    [ "$current_phase" = Released ] && [ "$current_policy" = Retain ] || {
      echo "STOP: $pv is phase=$current_phase policy=$current_policy; expected Released/Retain." >&2
      exit 1
    }

    printf 'Retained: PV=%s PHASE=%s RECLAIM=%s OLD_PVC=%s/%s\n' \
      "$pv" "$current_phase" "$current_policy" "$OLD_NS" "$pvc"
  done < "$OLD_VOLUME_MAP"
fi
```

If the PV or backing directory remains, inspect the local-path provisioner
instead of manually deleting an unverified directory:

```bash
kubectl -n local-path-storage logs \
  -l app=local-path-provisioner --since=20m
```

## 9. Continue with mTLS deployment

The old namespace is now retired and the operator watches the new namespace.
Continue at Phase C of
[User-provided mTLS with two-day rotation](USER-PROVIDED-MTLS-2-DAY-LAB.md).

Do not delete the cluster-scoped CFK CRDs or `production-retain`.

## Official reference

- [Delete a Confluent Platform deployment managed by CFK](https://docs.confluent.io/operator/current/co-delete-deployment.html)

The official sequence ends by deleting CFK. This environment deliberately
keeps the operator because the same release in `cfk-system` will manage
`production-mtls`; only its namespace scope changes after all old CRs are gone.
