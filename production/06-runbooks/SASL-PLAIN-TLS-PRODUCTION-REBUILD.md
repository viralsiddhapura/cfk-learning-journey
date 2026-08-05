# Rebuild CFK in `production` with SASL/PLAIN over TLS

This runbook intentionally destroys the old `prod` deployment, including its
Kafka records, KRaft metadata, PVCs, PVs, and node-local backing directories. It
then creates a fresh environment named `production`.

The target security model is:

```text
Kafka authentication mechanism: SASL/PLAIN
Kafka wire protocol:            SASL_SSL
Network encryption:             TLS
TLS client certificates:        Not required
Kafka authorization:            Not configured yet
REST authentication:            Not configured yet
External access:                Not configured
```

SASL/PLAIN supplies the username and password. TLS encrypts the connection and
authenticates the server certificate. This is **not mTLS** because clients are
not required to present certificates.

This is a greenfield rebuild because CFK does not support enabling TLS on a
TLS-disabled cluster, enabling or changing an existing Kafka/KRaft listener's
authentication mechanism, or enabling TLS later on a TLS-disabled Kafka REST
Admin API. Reapplying the old CRs with TLS fields is therefore not a supported
migration.

> **Irreversible operation**
>
> There is no rollback after the old Kafka and KRaft volumes are deleted. Do
> not run the destruction section if any record, topic, schema, connector
> offset, or cluster metadata must be retained.

## Important production qualification

The namespace is named `production`, but the current Docker/KIND design is a
production-like learning environment, not a genuinely highly available
production platform:

- `rancher.io/local-path` stores data on one Kubernetes node.
- `oneReplicaPerNode: false` permits all replicas to run on that one node.
- Losing the Docker node can lose every replica together.
- SASL users remain file-based Kubernetes Secrets.
- Kafka ACLs or Confluent RBAC are not enabled.
- The requested single replicas of Connect, Schema Registry, and Control
  Center are not highly available.

For a real production environment, use at least three failure-domain-aware
worker nodes, a supported CSI storage system, anti-affinity, backups, a managed
PKI or secrets manager, authorization, monitoring, and tested disaster
recovery.

## Repository paths

Run commands from the repository root:

```bash
cd cfk-learning-journey
```

The manifests used by this runbook are:

```text
production/
├── 00-platform/
│   ├── namespace.yaml
│   └── storageclass.yaml
├── 01-operator/
│   └── values.yaml
├── 02-security/
├── 03-components/
│   ├── kraftcontroller.yaml
│   ├── kafka.yaml
│   ├── connect.yaml
│   ├── schemaregistry.yaml
│   └── controlcenter.yaml
├── 04-policies/
│   └── network-policy.yaml
└── 05-workloads/
    ├── datagen-topic.yaml
    └── datagen-source-connector.yaml
```

## Phase 0: Preflight and variables

Confirm that the terminal points to the disposable cluster:

```bash
kubectl config current-context
kubectl cluster-info
kubectl get nodes -o wide
helm list -A
```

Define the names used below:

```bash
export OLD_NS=prod
export NEW_NS=production
export OPERATOR_NS=cfk-system
export CFK_RELEASE=confluent-operator
export CFK_CHART_VERSION=0.1718.10
export OLD_STORAGE_CLASS=prod-retain
export NEW_STORAGE_CLASS=production-retain
export MIGRATION_DIR="$HOME/.cfk-migration/$NEW_NS"
export OLD_VOLUME_MAP="$MIGRATION_DIR/cfk-prod-volume-map.tsv"
export CFK_CHART_PACKAGE="$MIGRATION_DIR/confluent-for-kubernetes-$CFK_CHART_VERSION.tgz"

umask 077
mkdir -p "$MIGRATION_DIR"
```

`0.1718.10` is the chart version audited for the existing CFK 3.3.0
installation. Verify it before teardown:

```bash
helm list -n "$OLD_NS"
helm status "$CFK_RELEASE" -n "$OLD_NS"
helm get values "$CFK_RELEASE" -n "$OLD_NS" -o yaml
kubectl get confluent -A
```

If the installed chart version differs, set `CFK_CHART_VERSION` to that exact
version, update `CFK_CHART_PACKAGE`, and review compatibility before
continuing. Stop if the old operator watches another namespace or
`kubectl get confluent -A` shows additional CFK resources that this runbook
does not account for.

Capture the old operator's custom values and cache the exact chart before
destroying anything:

```bash
helm get values "$CFK_RELEASE" \
  -n "$OLD_NS" \
  -o yaml \
  > "$MIGRATION_DIR/old-operator-values.yaml"

helm repo add confluentinc https://packages.confluent.io/helm
helm repo update
helm pull confluentinc/confluent-for-kubernetes \
  --version "$CFK_CHART_VERSION" \
  --destination "$MIGRATION_DIR"

test -s "$CFK_CHART_PACKAGE"
```

Render the future operator without installing it. This verifies that the chart
is locally available before the old operator is removed:

```bash
helm template "$CFK_RELEASE" "$CFK_CHART_PACKAGE" \
  --namespace "$OPERATOR_NS" \
  --skip-crds \
  --set namespaced=true \
  --set 'namespaceList={cfk-system,production}' \
  --set replicas=2 \
  > "$MIGRATION_DIR/new-operator-rendered.yaml"

test -s "$MIGRATION_DIR/new-operator-rendered.yaml"
```

Review `old-operator-values.yaml` for license references, image pull Secrets,
resource settings, telemetry, webhook TLS, and other non-default settings that
must be carried into the new values. If the old webhook used a user-provided
certificate, issue a new one for
`confluent-operator.cfk-system.svc`; a certificate for the old `prod` service
name is invalid after relocation.

Check capacity. The manifests use the decimal Kubernetes quantity `10G`, so
the plan requests 70 GB total (approximately 65.2 GiB): 30 GB for Kafka, 30 GB
for KRaft, and 10 GB for Control Center.

```bash
kubectl describe nodes
kubectl top nodes
kubectl top pods -A --containers
docker system df
df -h
```

`kubectl top` requires Metrics Server. If it is unavailable, use the remaining
commands and inspect Pod resource requests:

```bash
kubectl -n "$OLD_NS" get pods \
  -o custom-columns='POD:.metadata.name,CPU_REQUESTS:.spec.containers[*].resources.requests.cpu,MEMORY_REQUESTS:.spec.containers[*].resources.requests.memory'
```

## Phase 1: Capture the old storage mapping

The old StorageClass uses `Retain`. Deleting `prod` by itself therefore does
not guarantee that its PVs or node-local directories are removed.

Inspect the old environment:

```bash
kubectl -n "$OLD_NS" get confluent
kubectl -n "$OLD_NS" get pods,statefulsets,pvc
kubectl get storageclass prod-retain
```

Record every old PVC, PV, node, and local backing path:

```bash
printf 'PVC\tPV\tNODE\tPATH\n' > "$OLD_VOLUME_MAP"

for pvc_resource in $(kubectl -n "$OLD_NS" get pvc -o name)
do
  pvc=${pvc_resource#persistentvolumeclaim/}
  phase=$(kubectl -n "$OLD_NS" get pvc "$pvc" \
    -o jsonpath='{.status.phase}')
  pv=$(kubectl -n "$OLD_NS" get pvc "$pvc" \
    -o jsonpath='{.spec.volumeName}')

  [ "$phase" = "Bound" ] && [ -n "$pv" ] || {
    echo "STOP: PVC $pvc is not bound to a PV" >&2
    exit 1
  }

  node=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.nodeAffinity.required.nodeSelectorTerms[0].matchExpressions[0].values[0]}')
  backing_path=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.hostPath.path}')

  [ -n "$node" ] && [ -n "$backing_path" ] || {
    echo "STOP: PV $pv is not the expected node-local hostPath volume" >&2
    exit 1
  }

  printf '%s\t%s\t%s\t%s\n' "$pvc" "$pv" "$node" "$backing_path" \
    >> "$OLD_VOLUME_MAP"
done

column -t -s $'\t' "$OLD_VOLUME_MAP"
```

Prove that every captured PV belongs to `prod` before changing anything:

```bash
while IFS=$'\t' read -r pvc pv node backing_path
do
  [ "$pvc" = "PVC" ] && continue
  claim_namespace=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.claimRef.namespace}')

  if [ "$claim_namespace" != "$OLD_NS" ]; then
    echo "STOP: $pv belongs to namespace $claim_namespace" >&2
    exit 1
  fi
done < "$OLD_VOLUME_MAP"
```

Keep this file until all old backing paths have been verified as absent.

## Phase 2: Permanently destroy `prod`

### 2.1 Final confirmation

Enable fail-fast behavior in the terminal that performs the destructive
steps. A failed delete, patch, or wait must stop the sequence:

```bash
set -e
set -u
set -o pipefail
```

```bash
printf 'This permanently deletes namespace %s and its Kafka data.\n' "$OLD_NS"
printf 'Type DELETE-prod to continue: '
IFS= read -r confirmation
[ "$confirmation" = "DELETE-prod" ] || {
  echo "Aborted"
  exit 1
}
```

Do not start with `kubectl delete namespace prod`. The CFK operator currently
runs in that namespace and must remain alive while it completes CR finalizers.
Do not use `--force`, and do not manually strip finalizers.

### 2.2 Delete application CRs

The live namespace was audited with:

```bash
kubectl -n "$OLD_NS" get confluent -o name
```

The expected complete output is:

```text
connector.platform.confluent.io/sample-datagen-source
connect.platform.confluent.io/connect
controlcenter.platform.confluent.io/controlcenter
kafka.platform.confluent.io/kafka
kafkatopic.platform.confluent.io/sample-users
kraftcontroller.platform.confluent.io/kraftcontroller
schemaregistry.platform.confluent.io/schemaregistry
```

Stop and review the dependency semantics if the command shows anything else.
In particular, ClusterLink deletion can affect promoted or mirrored topics.
When a KafkaRestClass exists, delete it only after all CRs that reference it.

Delete the two audited application CRs by name:

```bash
kubectl -n "$OLD_NS" delete connector sample-datagen-source \
  --ignore-not-found \
  --wait=true \
  --timeout=10m

kubectl -n "$OLD_NS" delete kafkatopic sample-users \
  --ignore-not-found \
  --wait=true \
  --timeout=10m
```

### 2.3 Delete component CRs in dependency order

Delete the three audited components that depend on Kafka:

```bash
kubectl -n "$OLD_NS" delete controlcenter controlcenter \
  --ignore-not-found \
  --wait=true \
  --timeout=10m

kubectl -n "$OLD_NS" delete connect connect \
  --ignore-not-found \
  --wait=true \
  --timeout=10m

kubectl -n "$OLD_NS" delete schemaregistry schemaregistry \
  --ignore-not-found \
  --wait=true \
  --timeout=10m
```

Delete Kafka, then delete KRaft last because KRaft stores the Kafka cluster
metadata:

```bash
kubectl -n "$OLD_NS" delete kafka kafka \
  --ignore-not-found \
  --wait=true \
  --timeout=20m

kubectl -n "$OLD_NS" delete kraftcontroller kraftcontroller \
  --ignore-not-found \
  --wait=true \
  --timeout=20m
```

Verify that no CFK resources or Confluent Platform component
Pods/StatefulSets remain. The `confluent-operator` Deployment and Pod must
still be healthy at this point:

```bash
kubectl -n "$OLD_NS" get confluent
kubectl -n "$OLD_NS" get pods,statefulsets
kubectl -n "$OLD_NS" rollout status \
  deployment/confluent-operator \
  --timeout=5m

if [ -n "$(kubectl get confluent -A -o name)" ]; then
  echo "STOP: CFK resources still exist in the cluster" >&2
  kubectl get confluent -A
  exit 1
fi
```

If a CR remains in `Terminating`, investigate before continuing:

```bash
kubectl -n "$OLD_NS" get confluent
# Replace these two values with the stuck resource shown above.
RESOURCE_TYPE=kafka
RESOURCE_NAME=kafka
kubectl -n "$OLD_NS" get "$RESOURCE_TYPE" "$RESOURCE_NAME" -o yaml
kubectl -n "$OLD_NS" logs deployment/confluent-operator --since=15m
kubectl -n "$OLD_NS" get events --sort-by=.lastTimestamp
```

### 2.4 Change only the captured PVs to `Delete`

First prove that the protected map still exists, has data rows, and exactly
matches the PVCs currently in `prod`:

```bash
test -s "$OLD_VOLUME_MAP"
[ "$(wc -l < "$OLD_VOLUME_MAP")" -gt 1 ] || {
  echo "STOP: the old volume map has no data rows" >&2
  exit 1
}

if ! diff -u \
  <(tail -n +2 "$OLD_VOLUME_MAP" | cut -f1 | sort) \
  <(kubectl -n "$OLD_NS" get pvc \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | sort)
then
  echo "STOP: current PVCs do not match the captured map" >&2
  exit 1
fi
```

Validate every PV identity. These assertions intentionally bind this deletion
procedure to the audited local-path/KIND storage:

```bash
while IFS=$'\t' read -r pvc pv node backing_path
do
  [ "$pvc" = "PVC" ] && continue

  claim_namespace=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.claimRef.namespace}')
  claim_name=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.claimRef.name}')
  storage_class=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.storageClassName}')
  provisioner=$(kubectl get pv "$pv" \
    -o jsonpath='{.metadata.annotations.pv\.kubernetes\.io/provisioned-by}')
  reclaim_policy=$(kubectl get pv "$pv" \
    -o jsonpath='{.spec.persistentVolumeReclaimPolicy}')

  [ "$claim_namespace" = "$OLD_NS" ] &&
  [ "$claim_name" = "$pvc" ] &&
  [ "$storage_class" = "$OLD_STORAGE_CLASS" ] &&
  [ "$provisioner" = "rancher.io/local-path" ] &&
  [ "$reclaim_policy" = "Retain" ] || {
    echo "STOP: identity check failed for $pv" >&2
    exit 1
  }

  printf '%s\n' "$backing_path" |
    grep -Eq '^/var/local-path-provisioner/pvc-[A-Za-z0-9-]+_prod_data0-[A-Za-z0-9-]+$' || {
      echo "STOP: unexpected path for $pv: $backing_path" >&2
      exit 1
    }

  docker inspect "$node" >/dev/null
done < "$OLD_VOLUME_MAP"
```

Deleting the CRs left the retained volumes available for emergency recovery.
The next step crosses the physical data-destruction boundary. Confirm again:

```bash
printf 'Type DESTROY-prod-VOLUMES to continue: '
IFS= read -r confirmation
[ "$confirmation" = "DESTROY-prod-VOLUMES" ] || {
  echo "Volume destruction aborted"
  exit 1
}
```

Changing the StorageClass now would not alter PVs that already exist. Patch
each validated old PV directly:

```bash
while IFS=$'\t' read -r pvc pv node backing_path
do
  [ "$pvc" = "PVC" ] && continue

  kubectl patch pv "$pv" \
    --type=merge \
    -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}'
done < "$OLD_VOLUME_MAP"
```

Verify the result:

```bash
while IFS=$'\t' read -r pvc pv node backing_path
do
  [ "$pvc" = "PVC" ] && continue
  kubectl get pv "$pv" \
    -o custom-columns='PV:.metadata.name,CLAIM_NS:.spec.claimRef.namespace,CLAIM:.spec.claimRef.name,RECLAIM:.spec.persistentVolumeReclaimPolicy,STATUS:.status.phase'
done < "$OLD_VOLUME_MAP"
```

Every listed PV must show `CLAIM_NS=prod` and `RECLAIM=Delete`.

### 2.5 Delete the PVCs and verify storage deletion

Delete exactly the PVC names recorded in the reviewed map:

```bash
pvc_names=()
while IFS=$'\t' read -r pvc pv node backing_path
do
  [ "$pvc" = "PVC" ] && continue
  pvc_names+=("$pvc")
done < "$OLD_VOLUME_MAP"

kubectl -n "$OLD_NS" delete pvc "${pvc_names[@]}" \
  --wait=true \
  --timeout=10m
```

Wait for each captured PV object to disappear:

```bash
while IFS=$'\t' read -r pvc pv node backing_path
do
  [ "$pvc" = "PVC" ] && continue
  kubectl wait --for=delete "pv/$pv" --timeout=5m
done < "$OLD_VOLUME_MAP"
```

For the current local-path/KIND setup, verify that the provisioner also
removed each backing directory from its Docker node:

```bash
remaining_paths=0

while IFS=$'\t' read -r pvc pv node backing_path
do
  [ "$pvc" = "PVC" ] && continue
  [ -z "$backing_path" ] && continue

  if docker exec "$node" sh -c 'test ! -e "$1"' sh "$backing_path"; then
    echo "DELETED: $backing_path"
  else
    echo "STILL EXISTS: $backing_path"
    remaining_paths=1
  fi
done < "$OLD_VOLUME_MAP"

[ "$remaining_paths" -eq 0 ] ||
  echo "One or more local paths require investigation"
```

If a PV or path remains, do not pretend cleanup succeeded. Inspect:

```bash
kubectl get pv
kubectl -n local-path-storage logs \
  -l app=local-path-provisioner \
  --since=15m
```

As a last resort for this disposable local Docker cluster only, remove a
remaining captured path after a second confirmation:

```bash
printf 'Type DELETE-RETAINED-PATHS to continue: '
IFS= read -r confirmation
[ "$confirmation" = "DELETE-RETAINED-PATHS" ] || {
  echo "Manual path cleanup skipped"
  exit 1
}

while IFS=$'\t' read -r pvc pv node backing_path
do
  [ "$pvc" = "PVC" ] && continue
  [ -z "$backing_path" ] && continue

  if kubectl -n "$OLD_NS" get pvc "$pvc" >/dev/null 2>&1 ||
     kubectl get pv "$pv" >/dev/null 2>&1
  then
    echo "STOP: PVC or PV still exists for $backing_path" >&2
    exit 1
  fi

  printf '%s\n' "$backing_path" |
    grep -Eq '^/var/local-path-provisioner/pvc-[A-Za-z0-9-]+_prod_data0-[A-Za-z0-9-]+$' || {
      echo "STOP: unsafe path $backing_path" >&2
      exit 1
    }

  docker exec "$node" sh -eu -c '
    backing_path=$1
    test ! -L "$backing_path"
    test -d "$backing_path"
    rm -rf -- "$backing_path"
    test ! -e "$backing_path"
  ' sh "$backing_path"
done < "$OLD_VOLUME_MAP"
```

This manual fallback is specific to the current KIND/local-path environment.
Never translate it blindly to cloud disks or shared production storage.

Before continuing, repeat the hard absence check:

```bash
while IFS=$'\t' read -r pvc pv node backing_path
do
  [ "$pvc" = "PVC" ] && continue

  if kubectl get pv "$pv" >/dev/null 2>&1; then
    echo "STOP: old PV $pv still exists" >&2
    exit 1
  fi

  docker exec "$node" sh -c 'test ! -e "$1"' sh "$backing_path"
done < "$OLD_VOLUME_MAP"
```

### 2.6 Keep the old operator available for the controlled cutover

At this point the old component data is gone, but keep the old operator and
`prod` namespace temporarily. Phase 6 performs an immediate, controlled
operator cutover after the new namespaces, manifests, values, and local chart
package are ready.

Verify the safe holding state:

```bash
kubectl -n "$OLD_NS" get confluent
kubectl -n "$OLD_NS" rollout status \
  deployment/confluent-operator \
  --timeout=5m
helm status "$CFK_RELEASE" -n "$OLD_NS"
```

Keep the `platform.confluent.io` CRDs. They are cluster-scoped and are required
by the new CFK installation. Deleting a CRD also deletes every instance of that
kind cluster-wide.

If the destructive section was run in an interactive shell, restore its normal
error settings:

```bash
set +e
set +u
set +o pipefail
```

## Phase 3: Protect and rotate credentials

The files currently below `production/02-security/runtime` are tracked by Git,
despite the repository README describing them as ignored. Do not reuse those
passwords in the new environment.

Add this to `.gitignore`:

```gitignore
# Generated CFK credentials
production/02-security/runtime/**
!production/02-security/runtime/.gitkeep
```

Stop tracking the existing files without deleting the local copies:

```bash
git rm --cached -r production/02-security/runtime
git add -f production/02-security/runtime/.gitkeep
git status --short
```

If those credentials were ever pushed, consider them compromised. This
runbook generates replacements, so the old values remain permanently retired.
Follow your organization's incident and Git-history-cleanup policy if required.

New private keys and passwords are generated outside the repository.

## Phase 4: Update the manifests

Apply these edits before deploying anything.

### 4.1 Namespace

Set `production/00-platform/namespace.yaml` to:

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: production
  labels:
    environment: production
    app.kubernetes.io/part-of: confluent-platform
```

### 4.2 StorageClass

Rename `prod-retain` to `production-retain` in
`production/00-platform/storageclass.yaml`:

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: production-retain
provisioner: rancher.io/local-path
reclaimPolicy: Retain
volumeBindingMode: WaitForFirstConsumer
```

Keep `Retain` for the new environment to reduce accidental data loss. It does
not replace backups. Change every component `storageClass.name` to
`production-retain`.

### 4.3 Operator values

Set `production/01-operator/values.yaml` to:

```yaml
namespaced: true

namespaceList:
  - cfk-system
  - production

replicas: 2
```

The operator runs in `cfk-system` and reconciles resources in `production`.
Keeping the operator separate prevents deleting the application namespace from
simultaneously deleting its controller. Merge any required license, registry,
resource, telemetry, or webhook settings found in
`$MIGRATION_DIR/old-operator-values.yaml`; do not silently discard them.

### 4.4 Common TLS settings for all five component CRs

In each component manifest:

- Change `metadata.namespace` from `prod` to `production`.
- Add the CA annotation.
- Add top-level `spec.tls.autoGeneratedCerts: true`.

The common shape is:

```yaml
metadata:
  annotations:
    platform.confluent.io/managed-cert-ca-pair-secret: production-ca-pair
spec:
  tls:
    autoGeneratedCerts: true
```

Apply it to:

```text
kraftcontroller.yaml
kafka.yaml
connect.yaml
schemaregistry.yaml
controlcenter.yaml
```

Listener-level `tls.enabled: true` without top-level `spec.tls` is incomplete
and caused the previous CFK status message:

```text
missing .spec.tls. in spec
```

The localhost certificates from the KeyStore Explorer learning lab are not
valid Kubernetes service certificates. Supply the CA pair only; CFK generates
leaf certificates with the required Kubernetes DNS SANs.

### 4.5 KRaft Controller

Keep SASL/PLAIN on the controller listener and enable TLS:

```yaml
spec:
  tls:
    autoGeneratedCerts: true
  listeners:
    controller:
      authentication:
        type: plain
        jaasConfig:
          secretRef: kraft-sasl-server
      tls:
        enabled: true
```

Use three KRaft replicas. On the current single-node cluster,
`oneReplicaPerNode` must remain `false`; that permits scheduling but provides
no node-failure tolerance.

### 4.6 Kafka

Change the KRaft reference namespace and secure both Kafka listener paths:

```yaml
spec:
  tls:
    autoGeneratedCerts: true

  listeners:
    internal:
      authentication:
        type: plain
        jaasConfig:
          secretRef: kafka-sasl-server
      tls:
        enabled: true

    replication:
      authentication:
        type: plain
        jaasConfig:
          secretRef: kafka-sasl-server
      tls:
        enabled: true

    external:
      authentication:
        type: plain
        jaasConfig:
          secretRef: kafka-sasl-server
      tls:
        enabled: true

  dependencies:
    kRaftController:
      clusterRef:
        name: kraftcontroller
        namespace: production
      controllerListener:
        authentication:
          type: plain
          jaasConfig:
            secretRef: kafka-kraft-sasl-client
        tls:
          enabled: true

  services:
    kafkaRest:
      tls:
        enabled: true
```

The replication block secures broker-to-broker traffic on 9072. The external
listener block prevents the default 9092 path from becoming an unencrypted
bypass. No `externalAccess` block is added, so this runbook does not expose
Kafka through a LoadBalancer, NodePort, or ingress.

`authentication.type` remains `plain`. Do not put `SASL_SSL` in that field;
CFK derives the wire protocol from `type: plain` plus `tls.enabled: true`.

### 4.7 Connect

Use the new Kafka DNS name:

```yaml
spec:
  tls:
    autoGeneratedCerts: true
  dependencies:
    kafka:
      bootstrapEndpoint: kafka.production.svc.cluster.local:9071
      authentication:
        type: plain
        jaasConfig:
          secretRef: connect-kafka-sasl-client
      tls:
        enabled: true
```

The existing `/connectors` HTTP probes should not be used after the REST
listener becomes HTTPS. Replace their `path` fields with a local port check:

```yaml
  podTemplate:
    probe:
      readiness:
        useProcNetPortCheck: true
        port: 8083
        initialDelaySeconds: 60
        periodSeconds: 10
        timeoutSeconds: 10
        failureThreshold: 3
      liveness:
        useProcNetPortCheck: true
        port: 8083
        initialDelaySeconds: 120
        periodSeconds: 10
        timeoutSeconds: 30
        failureThreshold: 20
```

This proves that Connect is listening. The post-deployment HTTPS and connector
checks later in this runbook prove application health.

Rename its internal topics for clarity:

```yaml
  configOverrides:
    server:
      - group.id=production-connect
      - config.storage.topic=production-connect-configs
      - offset.storage.topic=production-connect-offsets
      - status.storage.topic=production-connect-status
```

Keep the existing replication factors of `3`.

### 4.8 Schema Registry

```yaml
spec:
  tls:
    autoGeneratedCerts: true
  dependencies:
    kafka:
      bootstrapEndpoint: kafka.production.svc.cluster.local:9071
      authentication:
        type: plain
        jaasConfig:
          secretRef: sr-kafka-sasl-client
      tls:
        enabled: true
```

### 4.9 Control Center

Use TLS for its server, Kafka dependency, and REST dependencies:

```yaml
spec:
  tls:
    autoGeneratedCerts: true
  dependencies:
    kafka:
      bootstrapEndpoint: kafka.production.svc.cluster.local:9071
      authentication:
        type: plain
        jaasConfig:
          secretRef: c3-kafka-sasl-client
      tls:
        enabled: true

    schemaRegistry:
      url: https://schemaregistry.production.svc.cluster.local:8081
      tls:
        enabled: true

    connect:
      - name: connect
        url: https://connect.production.svc.cluster.local:8083
        tls:
          enabled: true
```

Using `http://` together with `tls.enabled: true` is contradictory; the URLs
must be `https://`.

### 4.10 NetworkPolicy

Change its namespace to `production`. Permit ingress from workloads in
`production` and from the CFK operator in `cfk-system`:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: allow-production-and-cfk-ingress
  namespace: production
spec:
  podSelector: {}
  policyTypes:
    - Ingress
  ingress:
    - from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: production
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: cfk-system
          podSelector:
            matchLabels:
              app: confluent-operator
```

This policy does not restrict egress.

### 4.11 Workloads

For both workload files:

- Change `metadata.namespace` to `production`.
- Change every `clusterRef.namespace` or `connectClusterRef.namespace` to
  `production`.

### 4.12 Find stale configuration

After editing, this command should not find `prod`, `prod-retain`, old service
DNS names, or `http://` dependency URLs in active YAML:

```bash
grep -RInE \
  'namespace: prod$|prod-retain|\.prod\.svc|url: http://' \
  production/00-platform \
  production/01-operator \
  production/03-components \
  production/04-policies \
  production/05-workloads
```

Also update stale `prod` commands in `production/02-security/README.md`. The
older `SASL-PLAIN-AUTHENTICATION-VALIDATION.md` runbook targets
`SASL_PLAINTEXT`; do not run it unchanged against this TLS deployment.

Review every TLS setting:

```bash
grep -RInE \
  'autoGeneratedCerts|managed-cert-ca-pair-secret|tls:|enabled: true|authentication:|type: plain' \
  production/03-components
```

## Phase 5: Create the namespaces and StorageClass

```bash
kubectl apply -f production/00-platform/namespace.yaml
kubectl create namespace "$OPERATOR_NS" \
  --dry-run=client \
  -o yaml | kubectl apply -f -
kubectl apply -f production/00-platform/storageclass.yaml

kubectl get namespace "$NEW_NS" "$OPERATOR_NS"
kubectl get storageclass production-retain
```

## Phase 6: Install CFK in `cfk-system`

The old component CRs are gone, but the old operator is intentionally still
running in `prod`. Render and validate the replacement before starting the
short cutover.

```bash
set -e
set -u
set -o pipefail

helm upgrade --install "$CFK_RELEASE" \
  "$CFK_CHART_PACKAGE" \
  --namespace "$OPERATOR_NS" \
  --skip-crds \
  --values production/01-operator/values.yaml \
  --dry-run
```

Verify that the required same-version CRDs survived the old installation and
are Established before using `--skip-crds`:

```bash
for crd in \
  kraftcontrollers.platform.confluent.io \
  kafkas.platform.confluent.io \
  connects.platform.confluent.io \
  schemaregistries.platform.confluent.io \
  controlcenters.platform.confluent.io \
  kafkatopics.platform.confluent.io \
  connectors.platform.confluent.io
do
  kubectl get crd "$crd"
  kubectl wait \
    --for=condition=Established \
    "crd/$crd" \
    --timeout=2m
done
```

If a required CRD is absent or incompatible, stop and install the pinned
chart's matching CRDs deliberately. Do not continue with `--skip-crds`.

Record the current webhook objects and prove the old operator has no remaining
CRs:

```bash
kubectl get validatingwebhookconfigurations,mutatingwebhookconfigurations \
  -o name | grep -i confluent || true

kubectl -n "$OLD_NS" get confluent
kubectl -n "$OLD_NS" rollout status \
  deployment/confluent-operator \
  --timeout=5m
```

Uninstall the old release, verify it is gone, and immediately install the
cached replacement. The two operators must not overlap:

```bash
helm uninstall "$CFK_RELEASE" \
  -n "$OLD_NS" \
  --wait \
  --timeout=10m

if helm status "$CFK_RELEASE" -n "$OLD_NS" >/dev/null 2>&1; then
  echo "STOP: old Helm release still exists" >&2
  exit 1
fi

if kubectl -n "$OLD_NS" get deployment confluent-operator \
    >/dev/null 2>&1; then
  echo "STOP: old operator Deployment still exists" >&2
  exit 1
fi

helm upgrade --install "$CFK_RELEASE" \
  "$CFK_CHART_PACKAGE" \
  --namespace "$OPERATOR_NS" \
  --skip-crds \
  --values production/01-operator/values.yaml \
  --wait \
  --timeout=10m

kubectl -n "$OPERATOR_NS" rollout status \
  deployment/confluent-operator \
  --timeout=10m

kubectl -n "$OPERATOR_NS" get pods
kubectl get crd | grep platform.confluent.io
```

Verify that the operator ServiceAccount can create workloads in `production`:

```bash
kubectl auth can-i \
  --as=system:serviceaccount:cfk-system:confluent-for-kubernetes \
  --namespace=production \
  create statefulsets.apps
```

The expected answer is `yes`.

Only after the new operator is healthy, delete the now-empty old namespace:

```bash
kubectl delete namespace "$OLD_NS" \
  --wait=true \
  --timeout=10m
```

The old StorageClass is cluster-scoped. Refuse to delete it if any PV anywhere
or any PVC in any namespace still references it:

```bash
if kubectl get pv \
    -o jsonpath='{range .items[*]}{.spec.storageClassName}{"\n"}{end}' |
    grep -qx "$OLD_STORAGE_CLASS"
then
  echo "STOP: at least one PV still uses $OLD_STORAGE_CLASS" >&2
  exit 1
fi

if kubectl get pvc -A \
    -o jsonpath='{range .items[*]}{.spec.storageClassName}{"\n"}{end}' |
    grep -qx "$OLD_STORAGE_CLASS"
then
  echo "STOP: at least one PVC still uses $OLD_STORAGE_CLASS" >&2
  exit 1
fi

kubectl delete storageclass "$OLD_STORAGE_CLASS" \
  --ignore-not-found
```

Final old-environment checks:

```bash
if kubectl get namespace "$OLD_NS" >/dev/null 2>&1; then
  echo "STOP: old namespace still exists" >&2
  exit 1
fi

if kubectl get storageclass "$OLD_STORAGE_CLASS" >/dev/null 2>&1; then
  echo "STOP: old StorageClass still exists" >&2
  exit 1
fi

while IFS=$'\t' read -r pvc pv node backing_path
do
  [ "$pvc" = "PVC" ] && continue
  if kubectl get pv "$pv" >/dev/null 2>&1; then
    echo "STOP: old PV $pv still exists" >&2
    exit 1
  fi
done < "$OLD_VOLUME_MAP"

helm list -A
kubectl get validatingwebhookconfigurations,mutatingwebhookconfigurations \
  -o name | grep -i confluent || true

set +e
set +u
set +o pipefail
```

## Phase 7: Create the CA for CFK-managed certificates

For this internal production-like environment, CFK generates leaf
certificates from a CA that you supply.

Generate the CA outside the repository:

```bash
export PKI_DIR="$HOME/.cfk-pki/$NEW_NS"
umask 077
mkdir -p "$PKI_DIR"

openssl req -help 2>&1 | grep -q -- '-addext' || {
  echo "STOP: this OpenSSL does not support -addext" >&2
  exit 1
}

if [ -e "$PKI_DIR/ca-key.pem" ] || [ -e "$PKI_DIR/ca.pem" ]; then
  echo "STOP: CA files already exist; verify and reuse them instead of regenerating" >&2
  exit 1
fi

openssl genrsa \
  -out "$PKI_DIR/ca-key.pem" \
  3072

openssl req \
  -new \
  -x509 \
  -sha256 \
  -key "$PKI_DIR/ca-key.pem" \
  -out "$PKI_DIR/ca.pem" \
  -days 3650 \
  -subj "/CN=CFK Production Managed CA/O=CFK Learning" \
  -addext "basicConstraints=critical,CA:TRUE,pathlen:0" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -addext "subjectKeyIdentifier=hash"

chmod 600 "$PKI_DIR/ca-key.pem"
chmod 644 "$PKI_DIR/ca.pem"
```

If the CA files already exist from a partial run, skip the generation block.
Verify and reuse the same pair; silently regenerating it would make certificates
and truststores inconsistent. Verify the CA before using it:

```bash
openssl x509 \
  -in "$PKI_DIR/ca.pem" \
  -noout \
  -subject \
  -issuer \
  -dates \
  -fingerprint \
  -sha256

openssl x509 \
  -in "$PKI_DIR/ca.pem" \
  -noout \
  -text | grep -A4 'Basic Constraints'
```

The certificate must show `CA:TRUE` and key usage for certificate signing. Do
not use the one-day localhost CA from the earlier KeyStore Explorer lab. This
lab CA is valid for ten years so that it outlives CFK's shorter-lived leaf
certificates; certificate monitoring and a tested CA-rotation plan are still
required.

Create the CA-pair Secret used by CFK:

```bash
if kubectl -n "$NEW_NS" get secret production-ca-pair \
    >/dev/null 2>&1 ||
   kubectl -n "$NEW_NS" get configmap production-ca-cert \
    >/dev/null 2>&1
then
  echo "STOP: CA Secret or ConfigMap already exists; inspect the partial run" >&2
  exit 1
fi

kubectl -n "$NEW_NS" create secret tls production-ca-pair \
  --cert="$PKI_DIR/ca.pem" \
  --key="$PKI_DIR/ca-key.pem"
```

Publish only the public CA certificate for validation clients:

```bash
kubectl -n "$NEW_NS" create configmap production-ca-cert \
  --from-file=ca.pem="$PKI_DIR/ca.pem"
```

The CA private key is highly privileged. Restrict access to the Secret and the
local PKI directory. For a real production deployment, use the organization's
PKI, Vault, or another approved certificate lifecycle system.

## Phase 8: Generate fresh SASL/PLAIN credentials

Generate files outside the repository:

```bash
export SASL_DIR="$HOME/.cfk-secrets/$NEW_NS"
umask 077

if [ -e "$SASL_DIR/server/kafka/plain-users.json" ] ||
   [ -e "$SASL_DIR/server/kraft/plain-users.json" ]; then
  echo "STOP: SASL files already exist; verify and reuse them instead of regenerating" >&2
  exit 1
fi

mkdir -p \
  "$SASL_DIR/server/kafka" \
  "$SASL_DIR/server/kraft" \
  "$SASL_DIR/clients/kafka-to-kraft" \
  "$SASL_DIR/clients/connect-to-kafka" \
  "$SASL_DIR/clients/schemaregistry-to-kafka" \
  "$SASL_DIR/clients/c3-to-kafka" \
  "$SASL_DIR/clients/kafka-admin"

KAFKA_BROKER_PASSWORD=$(openssl rand -hex 24)
CONNECT_PASSWORD=$(openssl rand -hex 24)
SR_PASSWORD=$(openssl rand -hex 24)
C3_PASSWORD=$(openssl rand -hex 24)
KAFKA_ADMIN_PASSWORD=$(openssl rand -hex 24)
KRAFT_CONTROLLER_PASSWORD=$(openssl rand -hex 24)
KAFKA_TO_KRAFT_PASSWORD=$(openssl rand -hex 24)

printf '{"kafka-broker":"%s","connect":"%s","schemaregistry":"%s","controlcenter":"%s","kafka-admin":"%s"}\n' \
  "$KAFKA_BROKER_PASSWORD" \
  "$CONNECT_PASSWORD" \
  "$SR_PASSWORD" \
  "$C3_PASSWORD" \
  "$KAFKA_ADMIN_PASSWORD" \
  > "$SASL_DIR/server/kafka/plain-users.json"

printf 'username=kafka-broker\npassword=%s\n' \
  "$KAFKA_BROKER_PASSWORD" \
  > "$SASL_DIR/server/kafka/plain-interbroker.txt"

printf '{"kraft-controller":"%s","kafka-to-kraft":"%s"}\n' \
  "$KRAFT_CONTROLLER_PASSWORD" \
  "$KAFKA_TO_KRAFT_PASSWORD" \
  > "$SASL_DIR/server/kraft/plain-users.json"

printf 'username=kraft-controller\npassword=%s\n' \
  "$KRAFT_CONTROLLER_PASSWORD" \
  > "$SASL_DIR/server/kraft/plain-interbroker.txt"

printf 'username=kafka-to-kraft\npassword=%s\n' \
  "$KAFKA_TO_KRAFT_PASSWORD" \
  > "$SASL_DIR/clients/kafka-to-kraft/plain.txt"

printf 'username=connect\npassword=%s\n' \
  "$CONNECT_PASSWORD" \
  > "$SASL_DIR/clients/connect-to-kafka/plain.txt"

printf 'username=schemaregistry\npassword=%s\n' \
  "$SR_PASSWORD" \
  > "$SASL_DIR/clients/schemaregistry-to-kafka/plain.txt"

printf 'username=controlcenter\npassword=%s\n' \
  "$C3_PASSWORD" \
  > "$SASL_DIR/clients/c3-to-kafka/plain.txt"

printf 'username=kafka-admin\npassword=%s\n' \
  "$KAFKA_ADMIN_PASSWORD" \
  > "$SASL_DIR/clients/kafka-admin/plain.txt"

unset \
  KAFKA_BROKER_PASSWORD \
  CONNECT_PASSWORD \
  SR_PASSWORD \
  C3_PASSWORD \
  KAFKA_ADMIN_PASSWORD \
  KRAFT_CONTROLLER_PASSWORD \
  KAFKA_TO_KRAFT_PASSWORD
```

All files use Linux line endings because `printf` writes `\n`.

If these files already exist from a partial run, skip the generation block and
reuse the same set. Regenerating only one side of a client/server credential
pair causes an authentication outage.

Validate the generated material before creating Secrets:

```bash
python3 -m json.tool \
  "$SASL_DIR/server/kafka/plain-users.json" \
  >/dev/null

python3 -m json.tool \
  "$SASL_DIR/server/kraft/plain-users.json" \
  >/dev/null

credential_files=(
  "$SASL_DIR/server/kafka/plain-interbroker.txt"
  "$SASL_DIR/server/kraft/plain-interbroker.txt"
  "$SASL_DIR/clients/kafka-to-kraft/plain.txt"
  "$SASL_DIR/clients/connect-to-kafka/plain.txt"
  "$SASL_DIR/clients/schemaregistry-to-kafka/plain.txt"
  "$SASL_DIR/clients/c3-to-kafka/plain.txt"
  "$SASL_DIR/clients/kafka-admin/plain.txt"
)

for file in "${credential_files[@]}"
do
  [ "$(grep -Ec '^username=.+$' "$file")" -eq 1 ]
  [ "$(grep -Ec '^password=.+$' "$file")" -eq 1 ]

  if grep -q $'\r' "$file"; then
    echo "STOP: CRLF line ending found in $file" >&2
    exit 1
  fi
done
```

Create the Kubernetes Secrets:

The `create` commands intentionally fail if a Secret already exists. After a
partial run, inspect and reuse the existing local material; do not silently
replace an in-use CA or password set unless following an intentional rotation
procedure.

```bash
for secret in \
  kraft-sasl-server \
  kafka-kraft-sasl-client \
  kafka-sasl-server \
  connect-kafka-sasl-client \
  sr-kafka-sasl-client \
  c3-kafka-sasl-client \
  kafka-admin-sasl-client
do
  if kubectl -n "$NEW_NS" get secret "$secret" >/dev/null 2>&1; then
    echo "STOP: Secret $secret already exists; inspect the partial run" >&2
    exit 1
  fi
done

kubectl -n "$NEW_NS" create secret generic kraft-sasl-server \
  --from-file=plain-users.json="$SASL_DIR/server/kraft/plain-users.json" \
  --from-file=plain-interbroker.txt="$SASL_DIR/server/kraft/plain-interbroker.txt"

kubectl -n "$NEW_NS" create secret generic kafka-kraft-sasl-client \
  --from-file=plain-users.json="$SASL_DIR/server/kraft/plain-users.json" \
  --from-file=plain-interbroker.txt="$SASL_DIR/clients/kafka-to-kraft/plain.txt"

kubectl -n "$NEW_NS" create secret generic kafka-sasl-server \
  --from-file=plain-users.json="$SASL_DIR/server/kafka/plain-users.json" \
  --from-file=plain-interbroker.txt="$SASL_DIR/server/kafka/plain-interbroker.txt"

kubectl -n "$NEW_NS" create secret generic connect-kafka-sasl-client \
  --from-file=plain.txt="$SASL_DIR/clients/connect-to-kafka/plain.txt"

kubectl -n "$NEW_NS" create secret generic sr-kafka-sasl-client \
  --from-file=plain.txt="$SASL_DIR/clients/schemaregistry-to-kafka/plain.txt"

kubectl -n "$NEW_NS" create secret generic c3-kafka-sasl-client \
  --from-file=plain.txt="$SASL_DIR/clients/c3-to-kafka/plain.txt"

kubectl -n "$NEW_NS" create secret generic kafka-admin-sasl-client \
  --from-file=plain.txt="$SASL_DIR/clients/kafka-admin/plain.txt"
```

The `kafka-kraft-sasl-client` layout matches this repository's installed CFK
3.3.0 controller-listener configuration: `plain-interbroker.txt` is the
identity Kafka presents to KRaft, and that identity must exist with the same
password in KRaft's `plain-users.json`.

Verify only Secret names and key names, without decoding values:

```bash
for secret in \
  production-ca-pair \
  kraft-sasl-server \
  kafka-kraft-sasl-client \
  kafka-sasl-server \
  connect-kafka-sasl-client \
  sr-kafka-sasl-client \
  c3-kafka-sasl-client \
  kafka-admin-sasl-client
do
  printf '\n%s\n' "$secret"
  kubectl -n "$NEW_NS" get secret "$secret" \
    -o go-template='{{range $key,$value := .data}}{{printf "%s\n" $key}}{{end}}'
done
```

Kubernetes Secret values are base64-encoded, not inherently encrypted. Enable
Kubernetes encryption at rest and apply restrictive RBAC in a real production
cluster.

## Phase 9: Server-side validation of manifests

The CFK operator and CRDs must be installed before this check:

```bash
for manifest in \
  production/03-components/kraftcontroller.yaml \
  production/03-components/kafka.yaml \
  production/03-components/connect.yaml \
  production/03-components/schemaregistry.yaml \
  production/03-components/controlcenter.yaml \
  production/04-policies/network-policy.yaml \
  production/05-workloads/datagen-topic.yaml \
  production/05-workloads/datagen-source-connector.yaml
do
  echo "Validating $manifest"
  kubectl apply --dry-run=server -f "$manifest"
done
```

Resolve every strict-decoding or validation error before deployment.

## Phase 10: Deploy in dependency order

### 10.1 Network policy

```bash
kubectl apply -f production/04-policies/network-policy.yaml
```

### 10.2 KRaft

```bash
kubectl apply -f production/03-components/kraftcontroller.yaml

kubectl -n "$NEW_NS" wait \
  --for=jsonpath='{.status.readyReplicas}'=3 \
  kraftcontroller/kraftcontroller \
  --timeout=15m

kubectl -n "$NEW_NS" get kraftcontroller,pods,pvc
```

### 10.3 Kafka

```bash
kubectl apply -f production/03-components/kafka.yaml

kubectl -n "$NEW_NS" wait \
  --for=jsonpath='{.status.readyReplicas}'=3 \
  kafka/kafka \
  --timeout=20m

kubectl -n "$NEW_NS" get kafka,pods,pvc
```

### 10.4 Schema Registry and Connect

```bash
kubectl apply -f production/03-components/schemaregistry.yaml
kubectl apply -f production/03-components/connect.yaml

kubectl -n "$NEW_NS" wait \
  --for=jsonpath='{.status.readyReplicas}'=1 \
  schemaregistry/schemaregistry \
  --timeout=15m

kubectl -n "$NEW_NS" wait \
  --for=jsonpath='{.status.readyReplicas}'=1 \
  connect/connect \
  --timeout=20m
```

### 10.5 Control Center

```bash
kubectl apply -f production/03-components/controlcenter.yaml

kubectl -n "$NEW_NS" wait \
  --for=jsonpath='{.status.readyReplicas}'=1 \
  controlcenter/controlcenter \
  --timeout=20m
```

### 10.6 Topic and sample connector

```bash
kubectl apply -f production/05-workloads/datagen-topic.yaml

kubectl -n "$NEW_NS" wait \
  --for=jsonpath='{.status.state}'=CREATED \
  kafkatopic/sample-users \
  --timeout=10m

kubectl apply -f production/05-workloads/datagen-source-connector.yaml

kubectl -n "$NEW_NS" wait \
  --for=jsonpath='{.status.connectorState}'=RUNNING \
  connector/sample-datagen-source \
  --timeout=10m
```

## Phase 11: Verify health and encryption

### 11.1 Kubernetes and CFK status

```bash
kubectl -n "$NEW_NS" get confluent
kubectl -n "$NEW_NS" get pods -o wide
kubectl -n "$NEW_NS" get pvc
kubectl -n "$NEW_NS" get services
kubectl -n "$NEW_NS" get events \
  --sort-by=.lastTimestamp
```

Every component should eventually report `RUNNING`, and every intended Pod
should be `1/1 Running`.

Check CR conditions when a component is not healthy:

```bash
kubectl -n "$NEW_NS" describe kraftcontroller kraftcontroller
kubectl -n "$NEW_NS" describe kafka kafka
kubectl -n "$NEW_NS" describe connect connect
kubectl -n "$NEW_NS" describe schemaregistry schemaregistry
kubectl -n "$NEW_NS" describe controlcenter controlcenter
```

### 11.2 Prove Kafka and KRaft rendered `SASL_SSL`

```bash
kubectl -n "$NEW_NS" exec kafka-0 -c kafka -- \
  sh -c "grep '^listener.security.protocol.map=' /mnt/config/shared/kafka.properties"

kubectl -n "$NEW_NS" exec kraftcontroller-0 -c kraftcontroller -- \
  sh -c "grep '^listener.security.protocol.map=' /mnt/config/shared/kafka.properties"
```

The intended secured listeners must map to `SASL_SSL`. Investigate any
`SASL_PLAINTEXT` or `PLAINTEXT` entry before allowing clients to use it.

Check each Kafka client component:

```bash
kubectl -n "$NEW_NS" exec connect-0 -c connect -- \
  grep -E '(^|[.])security[.]protocol=' \
  /mnt/config/shared/connect.properties

kubectl -n "$NEW_NS" exec schemaregistry-0 -c schemaregistry -- \
  grep -E '(^|[.])security[.]protocol=' \
  /mnt/config/shared/schemaregistry.properties

kubectl -n "$NEW_NS" exec controlcenter-0 -c controlcenter -- \
  grep -E '(^|[.])security[.]protocol=' \
  /mnt/config/shared/controlcenter.properties
```

Kafka client paths should show `SASL_SSL`.

### 11.3 Inspect generated certificates

```bash
kubectl -n "$NEW_NS" get secrets |
  grep -E 'generated|jks|tls|ca-pair'

kubectl -n "$NEW_NS" get kafka kafka \
  -o jsonpath='{.status.listeners.internal.internalEndpoint}{"\n"}{.status.listeners.external.internalEndpoint}{"\n"}{.status.services.kafka-rest.internalEndpoint}{"\n"}'

kubectl -n "$NEW_NS" get connect connect \
  -o jsonpath='{.status.restConfig.internalEndpoint}{"\n"}'

kubectl -n "$NEW_NS" get schemaregistry schemaregistry \
  -o jsonpath='{.status.restConfig.internalEndpoint}{"\n"}'

kubectl -n "$NEW_NS" get controlcenter controlcenter \
  -o jsonpath='{.status.restConfig.internalEndpoint}{"\n"}'
```

The REST endpoints and Kafka REST Admin endpoint must begin with `https://`.

### 11.4 Independent TLS and SASL test

Create a disposable client that receives the public CA and the dedicated admin
credential:

```bash
kubectl -n "$NEW_NS" apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: sasl-tls-check
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  containers:
    - name: client
      image: docker.io/confluentinc/cp-server:7.9.8
      command: ["/bin/sh", "-c", "sleep 3600"]
      volumeMounts:
        - name: credential
          mountPath: /mnt/credential
          readOnly: true
        - name: ca
          mountPath: /mnt/ca
          readOnly: true
  volumes:
    - name: credential
      secret:
        secretName: kafka-admin-sasl-client
    - name: ca
      configMap:
        name: production-ca-cert
EOF

kubectl -n "$NEW_NS" wait \
  --for=condition=Ready \
  pod/sasl-tls-check \
  --timeout=5m
```

Prove that the certificate chain and every internal service hostname validate:

```bash
for endpoint in \
  kafka.production.svc.cluster.local:9071 \
  kraftcontroller.production.svc.cluster.local:9074 \
  kafka.production.svc.cluster.local:8090 \
  connect.production.svc.cluster.local:8083 \
  schemaregistry.production.svc.cluster.local:8081 \
  controlcenter.production.svc.cluster.local:9021
do
  host=${endpoint%:*}
  echo "Verifying $endpoint"

  kubectl -n "$NEW_NS" exec -i sasl-tls-check -c client -- \
    openssl s_client \
    -connect "$endpoint" \
    -servername "$host" \
    -CAfile /mnt/ca/ca.pem \
    -verify_return_error \
    -verify_hostname "$host" \
    </dev/null
done
```

Each command must exit successfully and show:

```text
Verify return code: 0 (ok)
```

Verify the HTTPS application endpoints with CA validation:

```bash
kubectl -n "$NEW_NS" exec sasl-tls-check -c client -- \
  curl -fsS \
  --cacert /mnt/ca/ca.pem \
  https://connect.production.svc.cluster.local:8083/

kubectl -n "$NEW_NS" exec sasl-tls-check -c client -- \
  curl -fsS \
  --cacert /mnt/ca/ca.pem \
  https://schemaregistry.production.svc.cluster.local:8081/subjects

kubectl -n "$NEW_NS" exec sasl-tls-check -c client -- \
  curl -fsS \
  --cacert /mnt/ca/ca.pem \
  https://controlcenter.production.svc.cluster.local:9021/2.0/status/app_info

kubectl -n "$NEW_NS" exec sasl-tls-check -c client -- \
  curl -fsS \
  --cacert /mnt/ca/ca.pem \
  https://kafka.production.svc.cluster.local:8090/kafka/v3/clusters
```

Create a protected temporary Kafka client configuration, list topics, and then
prove that the same username with a wrong password is rejected:

```bash
kubectl -n "$NEW_NS" exec sasl-tls-check -c client -- \
  sh -ec '
    umask 077
    username=$(sed -n "s/^username=//p" /mnt/credential/plain.txt)
    password=$(sed -n "s/^password=//p" /mnt/credential/plain.txt)

    test -n "$username" || {
      echo "Missing username" >&2
      exit 1
    }
    test -n "$password" || {
      echo "Missing password" >&2
      exit 1
    }

    config=$(mktemp /tmp/kafka-client.XXXXXX)
    bad_config=$(mktemp /tmp/kafka-client-bad.XXXXXX)
    trap "rm -f \"$config\" \"$bad_config\"" EXIT HUP INT TERM

    printf "%s\n" \
      "security.protocol=SASL_SSL" \
      "sasl.mechanism=PLAIN" \
      "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$username\" password=\"$password\";" \
      "ssl.truststore.type=PEM" \
      "ssl.truststore.location=/mnt/ca/ca.pem" \
      > "$config"

    kafka-topics \
      --bootstrap-server kafka.production.svc.cluster.local:9071 \
      --command-config "$config" \
      --list

    printf "%s\n" \
      "security.protocol=SASL_SSL" \
      "sasl.mechanism=PLAIN" \
      "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$username\" password=\"intentionally-wrong-password\";" \
      "ssl.truststore.type=PEM" \
      "ssl.truststore.location=/mnt/ca/ca.pem" \
      > "$bad_config"

    set +e
    output=$(kafka-broker-api-versions \
      --bootstrap-server kafka.production.svc.cluster.local:9071 \
      --command-config "$bad_config" 2>&1)
    result=$?
    set -e

    if [ "$result" -eq 0 ]; then
      echo "FAIL: Kafka accepted the wrong password" >&2
      exit 1
    fi

    if printf "%s\n" "$output" |
       grep -Eiq "SaslAuthenticationException|authentication failed|failed authentication|invalid credentials"
    then
      echo "PASS: Kafka explicitly rejected the wrong password"
    else
      echo "INCONCLUSIVE: failure was not an explicit SASL rejection" >&2
      printf "%s\n" "$output" | tail -n 25
      exit 2
    fi
  '
```

A successful topic list proves that:

1. DNS and networking work.
2. The TLS chain and hostname are trusted.
3. The listener negotiates TLS.
4. Kafka accepts the SASL/PLAIN identity.
5. Kafka explicitly rejects an incorrect password.

Delete the test Pod:

```bash
kubectl -n "$NEW_NS" delete pod sasl-tls-check
```

### 11.5 Check logs for security failures

The local machine does not currently have `rg`, so these commands use `grep`:

```bash
kubectl -n "$NEW_NS" logs \
  -l app=kafka \
  -c kafka \
  --since=15m \
  --prefix |
  grep -Ei \
  'SSLHandshakeException|PKIX|certificate|SaslAuthenticationException|authentication failed|failed authentication'

kubectl -n "$NEW_NS" logs \
  -l app=kraftcontroller \
  -c kraftcontroller \
  --since=15m \
  --prefix |
  grep -Ei \
  'SSLHandshakeException|PKIX|certificate|SaslAuthenticationException|authentication failed|failed authentication'

for pod in connect-0 schemaregistry-0 controlcenter-0
do
  kubectl -n "$NEW_NS" logs "$pod" --since=15m |
    grep -Ei \
    'SSLHandshakeException|PKIX|certificate|SaslAuthenticationException|authentication failed|failed authentication'
done
```

No output is good only after the positive checks have passed. A lack of error
logs by itself is not proof that authentication or TLS works.

### 11.6 Access Control Center

```bash
kubectl -n "$NEW_NS" port-forward \
  service/controlcenter \
  9021:9021
```

Open:

```text
https://localhost:9021
```

The CFK-generated certificate is issued by the private CA and for Kubernetes
service DNS names, not `localhost`. Through port-forward, the browser can
report both an untrusted private CA and a hostname mismatch. Do not disable
certificate validation in application configuration. For strict external
browser trust, later configure supported external access and a certificate
whose SAN contains the external DNS name.

## Phase 12: Troubleshooting decision table

| Symptom | Most likely cause | Evidence command | Corrective direction |
|---|---|---|---|
| CFK says `missing .spec.tls. in spec` | Listener TLS was enabled without top-level certificate configuration | `kubectl -n production get <kind> <name> -o yaml` | Add `spec.tls.autoGeneratedCerts: true` and the CA annotation |
| `SaslAuthenticationException` | Client password does not match the server `plain-users.json` entry | Component logs and the disposable client test | Correct both sides, update Secrets, and follow a controlled restart/reconcile procedure |
| `SSLHandshakeException` or `PKIX path building failed` | Missing or wrong CA trust | Component logs; `openssl s_client` | Use the common CA and keep `ignoreTrustStoreConfig` disabled |
| Hostname verification failure | Certificate SAN does not contain the endpoint DNS name | `openssl s_client -verify_hostname ...` | Use the CFK-generated service certificate or issue a correct external certificate |
| KRaft or Kafka remains `Pending` | Insufficient CPU/memory/storage or scheduling constraints | `kubectl describe pod`; `kubectl describe node` | Increase Docker resources or adjust lab-only placement/resource settings |
| PVC remains `Pending` | StorageClass missing or provisioner unavailable | `kubectl describe pvc`; provisioner logs | Create `production-retain` and repair the provisioner |
| Connect is `Running` but `0/1` | Probe is incompatible with HTTPS or service is not ready | `kubectl describe pod connect-0`; logs | Use the port-check probe and fix underlying Connect/Kafka errors |
| Control Center port-forward refuses connection | C3 is restarting or not listening on 9021 yet | `kubectl get pod -w`; `kubectl logs --previous` | Fix the startup/OOM/TLS issue and wait for Ready |
| Component is healthy but operation is denied | Authorization is enabled and the authenticated principal lacks permission, or a REST/application permission rejected it | Broker/component logs | Identify the denying layer, then correct its ACL, RBAC, REST auth, or application policy |

## Completion criteria

The rebuild is complete only when all statements are true:

- `prod`, `prod-retain`, all captured old PVs, and their old local-path
  directories are gone.
- The CFK operator is healthy in `cfk-system`.
- Only the new namespace `production` contains the Confluent components.
- Three KRaft Pods and three Kafka Pods are Ready.
- Connect, Schema Registry, and Control Center are Ready.
- Every component CR has top-level auto-generated TLS configured.
- Kafka and KRaft listener maps show `SASL_SSL`, with no unintended plaintext
  listener.
- Connect, Schema Registry, and Control Center Kafka clients show `SASL_SSL`.
- The independent TLS handshake returns verification code `0`.
- CA-verified HTTPS requests succeed for Connect, Schema Registry, Control
  Center, and Kafka REST Admin.
- The independent Kafka client lists topics with the SASL/PLAIN credential.
- The same client identity with an incorrect password is explicitly rejected.
- Logs contain no active TLS trust or SASL authentication failures.
- No new password or CA private key is tracked by Git.

## Official references

- [Plan a CFK deployment: unsupported in-place security changes](https://docs.confluent.io/operator/current/co-plan.html#upgrades-and-updates)
- [Configure network encryption with CFK](https://docs.confluent.io/operator/current/co-network-encryption.html)
- [Manage CFK-generated certificates](https://docs.confluent.io/operator/current/co-manage-certificates.html)
- [Configure Kafka and KRaft authentication with CFK](https://docs.confluent.io/operator/current/co-authenticate-kafka.html)
- [SASL/PLAIN and why it should use TLS](https://docs.confluent.io/platform/current/security/authentication/sasl/plain/overview.html)
- [Configure KRaft with CFK](https://docs.confluent.io/operator/current/co-configure-kraft.html)
- [Delete a CFK deployment in dependency order](https://docs.confluent.io/operator/current/co-delete-deployment.html)
- [Kubernetes PV reclaim policies](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#reclaiming)
- [Official CFK KRaft SASL/SSL auto-generated certificate example](https://github.com/confluentinc/confluent-kubernetes-examples/tree/master/security/kraft_sasl_ssl_autogenerated)
