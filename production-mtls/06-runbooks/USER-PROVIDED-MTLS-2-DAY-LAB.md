# User-provided mTLS with two-day certificate rotation

This runbook builds a **new** CFK environment named `production-mtls`. It uses
user-provided PEM certificates for server-side and client-side mTLS, then
rotates the two-day leaf certificates while the cluster is running.

It does not automatically modify, stop, or delete the existing `production`
namespace. If you are replacing that environment, complete
[Retire the old production namespace](RETIRE-OLD-PRODUCTION-NAMESPACE.md)
after Phase A and instead of Phase B, then continue here at Phase C.

> **Lab lifetime warning:** Two-day leaf certificates are useful for observing
> rotation, but they are not a production validity period. Rotate them before
> expiry. User-provided certificates are not automatically renewed by CFK.

## 1. Why this is a new environment

The existing `production` cluster was created with auto-generated certificates
and SASL/PLAIN listener authentication. CFK does not support changing the TLS
certificate mechanism or changing an existing Kafka listener's authentication
mechanism in place. Applying the mTLS manifests over that cluster is therefore
not a supported migration.

This lab uses:

- Namespace: `production-mtls`
- CFK / init container: `3.3.0`
- Confluent Platform: `7.9.8`
- Three KRaft controllers and three Kafka brokers
- One Connect, one Schema Registry, and one Control Center
- Existing cluster-scoped StorageClass: `production-retain`

Running both complete environments concurrently may exceed the CPU and memory
available to a single-node Docker/KIND cluster. Use a second cluster, increase
Docker resources, or deliberately retire the old environment with the linked
cleanup runbook before starting this lab.

## 2. What is authenticated

All leaf certificates are signed by one lab CA. Each Confluent component has a
different certificate identity. Kafka extracts the certificate Common Name
(`CN`) as the authenticated principal.

| Connection | TLS server identity | mTLS client identity |
|---|---|---|
| Kafka broker to KRaft controller | `CN=kraftcontroller` | `CN=kafka` |
| KRaft controller to KRaft controller | `CN=kraftcontroller` | `CN=kraftcontroller` |
| KRaft controller to Kafka replication listener | `CN=kafka` | `CN=kraftcontroller` |
| Kafka inter-broker replication | `CN=kafka` | `CN=kafka` |
| Connect to Kafka internal listener | `CN=kafka` | `CN=connect` |
| Schema Registry to Kafka internal listener | `CN=kafka` | `CN=schemaregistry` |
| Control Center to Kafka internal listener | `CN=kafka` | `CN=controlcenter` |
| Lab administrator to Kafka | `CN=kafka` | `CN=kafka-admin` |

The component certificates contain both `serverAuth` and `clientAuth` extended
key usages because the same component acts in both roles. The standalone
`kafka-admin` certificate is client-only.

Control Center's connections to the Connect and Schema Registry REST APIs use
server-authenticated HTTPS in this lab; those REST APIs are not configured to
require client certificates. Connect, Schema Registry, Control Center, and the
Control Center UI also have no Basic, LDAP, OAuth, or other application-level
REST authentication in this lab. Those are separate security boundaries.

Kafka's TCP internal and replication listeners, plus KRaft's controller
listener, require mTLS. Kafka's embedded REST service uses server-authenticated
HTTPS only. No external Kafka access is configured; add the real advertised
DNS names to a new certificate before deliberately exposing a listener.

**mTLS authenticates identity; it does not grant permissions.** This lab does
not enable Kafka ACLs or Confluent RBAC. Add authorization as a separate,
explicit phase after mTLS is healthy.

## 3. Certificate design

| Item | Validity | Stored where | Purpose |
|---|---:|---|---|
| Lab root CA | 365 days | Local PKI directory only | Signs and validates leaf certificates |
| Component leaf certificates | 2 days | Local PKI directory and Kubernetes Secrets | Server and client identity |
| Kafka admin leaf certificate | 2 days | Local PKI directory and one Kubernetes Secret | Test client identity |
| CA private key | No inherent expiry; rotate with the CA policy | Local PKI directory only, encrypted | Signing only; never uploaded to Kubernetes |

The scripts produce each CFK component's PEM Group 1 Secret with exactly these
keys:

- `fullchain.pem`
- `privkey.pem`
- `cacerts.pem`

The standalone `tls-kafka-admin` test-client Secret also contains PKCS#12
keystore/truststore files and Kafka client property files. It is not referenced
by a CFK component CR.

The CA remains stable during a normal leaf rotation. That provides an overlap
window: generation 1 and generation 2 certificates are both trusted while the
components roll one at a time. CA rotation is a different, three-stage process
and is not mixed into this exercise.

Generated material defaults to:

```text
~/.cfk-pki/production-mtls/
├── ca/
│   ├── ca.pem
│   ├── ca-key.pem
│   └── ca-passphrase
└── releases/
    ├── generation-1-.../
    └── generation-2-.../
```

The scripts refuse to put this directory inside the Git repository.

## 4. Files in this lab

```text
production-mtls/
├── 00-platform/
│   └── namespace.yaml
├── 01-operator/
│   └── values.yaml
├── 02-security/
│   └── scripts/
│       ├── generate-pki.sh
│       ├── inspect-generation.sh
│       ├── health-gate.sh
│       ├── publish-secret.sh
│       ├── rotate-component.sh
│       ├── verify-live-generation.sh
│       └── verify-live-mtls.sh
├── 03-components/
│   ├── kraftcontroller.yaml
│   ├── kafka.yaml
│   ├── connect.yaml
│   ├── schemaregistry.yaml
│   └── controlcenter.yaml
├── 04-policies/
│   └── network-policy.yaml
├── 05-workloads/
│   └── mtls-client.yaml
└── 06-runbooks/
    ├── RETIRE-OLD-PRODUCTION-NAMESPACE.md
    └── USER-PROVIDED-MTLS-2-DAY-LAB.md
```

Run all commands from the repository root.

## 5. Phase A: preflight

### 5.1 Confirm the target cluster

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(kubectl config current-context)"

printf 'context=%s namespace=%s\n' "$EXPECTED_CONTEXT" "$MTLS_NAMESPACE"
kubectl cluster-info
kubectl get nodes -o wide
kubectl get storageclass production-retain
kubectl get crd kafkas.platform.confluent.io
kubectl get crd kraftcontrollers.platform.confluent.io
kubectl get namespace "$MTLS_NAMESPACE"
```

Do not continue if the context points to the wrong cluster or the StorageClass
does not exist. The final namespace command should report `NotFound`. If
`production-mtls` already exists, stop and decide whether this is a carefully
reviewed resume or a clean rebuild; do not unknowingly overlay an earlier lab.

After you visually confirm the context, persist it outside the repository so a
later terminal cannot silently select a different cluster:

```bash
mkdir -p "$PKI_ROOT"
chmod 700 "$PKI_ROOT"
printf '%s\n' "$EXPECTED_CONTEXT" > "$PKI_ROOT/kube-context.id"
chmod 600 "$PKI_ROOT/kube-context.id"
```

### 5.2 Confirm local tools

```bash
kubectl version --client
helm version
openssl version
keytool -help >/dev/null
```

The scripts require OpenSSL 3 or newer. The Apple-provided LibreSSL binary is
not sufficient; on macOS, put a Homebrew OpenSSL 3 binary earlier in `PATH`.

### 5.3 Confirm capacity

```bash
kubectl top nodes
kubectl get pods -A -o wide
```

If Metrics Server is unavailable, inspect Docker Desktop's CPU, memory, and
disk allocation instead. Three brokers, three controllers, and Control Center
are heavy for a single-node laptop cluster.

## 6. Phase B: create the namespace and expand operator scope

Create the namespace first:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"

kubectl apply \
  -f production-mtls/00-platform/namespace.yaml
```

Inspect the currently installed Helm release and preserve its chart version:

```bash
helm list -n cfk-system
helm get values confluent-operator -n cfk-system
```

Helm list values replace the complete `namespaceList`. The committed
`01-operator/values.yaml` intentionally contains only `cfk-system` and
`production-mtls` because the retirement runbook removes the old environment.
If `production` still exists and must remain managed during a parallel
migration, add it to the list before upgrading. Never remove a namespace from
the operator watch list while CFK CRs still exist there.

This repository currently targets the installed CFK 3.3.0 chart shown by that
command:

```bash
export CFK_CHART_VERSION='0.1718.10'
```

If `helm list` reports a different chart version, stop and reconcile the
operator, CRDs, and `confluent-init-container` versions before continuing.

Have the existing operator also watch `production-mtls`:

```bash
helm upgrade confluent-operator \
  confluentinc/confluent-for-kubernetes \
  --kube-context "$EXPECTED_CONTEXT" \
  --namespace cfk-system \
  --reuse-values \
  --version "$CFK_CHART_VERSION" \
  --atomic \
  --wait \
  --timeout 10m \
  -f production-mtls/01-operator/values.yaml
```

Verify the operator before continuing:

```bash
kubectl -n cfk-system rollout status \
  deployment/confluent-operator \
  --timeout=10m

kubectl -n cfk-system get deployment,pod
```

Do not omit the chart version. Accidentally upgrading CFK while changing its
namespace scope would combine two independent changes.

## 7. Phase C: issue generation 1 certificates

Set the lab variables:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
export LEAF_DAYS=2
export CA_DAYS=365
export GEN1="generation-1-$(date -u +%Y%m%dT%H%M%SZ)"
```

Generate and inspect the PKI:

```bash
production-mtls/02-security/scripts/generate-pki.sh "$GEN1"

production-mtls/02-security/scripts/inspect-generation.sh "$GEN1"

printf '%s\n' "$GEN1" > "$PKI_ROOT/generation-1.id"
```

The inspection must report:

- matching certificate and private keys;
- valid CA chains;
- `serverAuth` and `clientAuth` for component certificates;
- `clientAuth` for `kafka-admin`;
- service and pod wildcard SANs;
- at least 46 hours remaining and less than 49 hours remaining.

Record the initial fingerprints and expiry times:

```bash
for component in kafka kraftcontroller connect schemaregistry controlcenter kafka-admin
do
  echo "$component"
  openssl x509 \
    -in "$PKI_ROOT/releases/$GEN1/$component/fullchain.pem" \
    -noout -serial -dates -fingerprint -sha256
done
```

Back up the encrypted CA directory to an approved secret-management location.
Do not copy `ca-key.pem` into Kubernetes or Git.

## 8. Phase D: publish generation 1 Secrets

Publish one Secret per identity before creating any CFK component:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
export GEN1="$(cat "$PKI_ROOT/generation-1.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"

for component in kafka kraftcontroller connect schemaregistry controlcenter kafka-admin
do
  production-mtls/02-security/scripts/publish-secret.sh \
    "$GEN1" "$component"
done
```

The publication and rotation scripts require `EXPECTED_CONTEXT` and refuse to
write when the current kubectl context differs from the recorded lab context.
They also require at least six hours of certificate validity by default and
refuse an expired or imminently expiring certificate even during rollback.

Confirm names and resource versions without displaying Secret data:

```bash
kubectl -n "$MTLS_NAMESPACE" get secret \
  tls-kafka \
  tls-kraftcontroller \
  tls-connect \
  tls-schemaregistry \
  tls-controlcenter \
  tls-kafka-admin \
  -o custom-columns='NAME:.metadata.name,RESOURCE_VERSION:.metadata.resourceVersion,CREATED:.metadata.creationTimestamp'
```

Confirm the expected keys in one Secret, without decoding their values:

```bash
kubectl -n "$MTLS_NAMESPACE" get secret tls-kafka \
  -o go-template='{{range $key, $value := .data}}{{$key}}{{"\n"}}{{end}}'
```

If the initial publication loop is interrupted, do not add rotation overrides
and do not rerun components whose Secrets already exist. List the six Secrets,
then run `publish-secret.sh "$GEN1" <component>` only for the missing names.
The component-to-Secret mapping is:

| Component argument | Secret |
|---|---|
| `kafka` | `tls-kafka` |
| `kraftcontroller` | `tls-kraftcontroller` |
| `connect` | `tls-connect` |
| `schemaregistry` | `tls-schemaregistry` |
| `controlcenter` | `tls-controlcenter` |
| `kafka-admin` | `tls-kafka-admin` |

## 9. Phase E: validate and deploy the manifests

Rehydrate the target state if this is a new terminal:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
```

### 9.1 Server-side schema validation

```bash
for manifest in \
  production-mtls/04-policies/network-policy.yaml \
  production-mtls/03-components/kraftcontroller.yaml \
  production-mtls/03-components/kafka.yaml \
  production-mtls/03-components/connect.yaml \
  production-mtls/03-components/schemaregistry.yaml \
  production-mtls/03-components/controlcenter.yaml \
  production-mtls/05-workloads/mtls-client.yaml
do
  kubectl apply --dry-run=server -f "$manifest"
done
```

Stop on any strict-decoding or validation error.

### 9.2 Apply KRaft first

```bash
kubectl apply \
  -f production-mtls/03-components/kraftcontroller.yaml

kubectl -n "$MTLS_NAMESPACE" get kraftcontroller,pod -w
```

In a second terminal, wait for all three controllers:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"

kubectl -n "$MTLS_NAMESPACE" wait \
  --for=create statefulset/kraftcontroller --timeout=10m

for ordinal in 0 1 2
do
  kubectl -n "$MTLS_NAMESPACE" wait \
    --for=create "pod/kraftcontroller-$ordinal" --timeout=10m
  kubectl -n "$MTLS_NAMESPACE" wait \
    --for=condition=Ready "pod/kraftcontroller-$ordinal" --timeout=20m
done

kubectl -n "$MTLS_NAMESPACE" rollout status \
  statefulset/kraftcontroller --timeout=20m

kubectl -n "$MTLS_NAMESPACE" get kraftcontroller kraftcontroller \
  -o jsonpath='replicas={.status.replicas} ready={.status.readyReplicas} phase={.status.phase}{"\n"}'
```

Do not continue until the final line reports
`replicas=3 ready=3 phase=RUNNING`.

### 9.3 Apply Kafka

```bash
kubectl apply \
  -f production-mtls/03-components/kafka.yaml

kubectl -n "$MTLS_NAMESPACE" wait \
  --for=create statefulset/kafka --timeout=10m

for ordinal in 0 1 2
do
  kubectl -n "$MTLS_NAMESPACE" wait \
    --for=create "pod/kafka-$ordinal" --timeout=10m
  kubectl -n "$MTLS_NAMESPACE" wait \
    --for=condition=Ready "pod/kafka-$ordinal" --timeout=30m
done

kubectl -n "$MTLS_NAMESPACE" rollout status \
  statefulset/kafka --timeout=30m

kubectl -n "$MTLS_NAMESPACE" get kafka,kraftcontroller,pod
```

### 9.4 Apply the client components and test Pod

```bash
kubectl apply \
  -f production-mtls/03-components/connect.yaml \
  -f production-mtls/03-components/schemaregistry.yaml \
  -f production-mtls/03-components/controlcenter.yaml \
  -f production-mtls/05-workloads/mtls-client.yaml

kubectl -n "$MTLS_NAMESPACE" get \
  connect,schemaregistry,controlcenter,pod -w
```

Do not treat `Running` as sufficient. Every component Pod must be `Ready` and
the CFK custom resource must report `RUNNING`.

In a second terminal, wait for the four new Pods and run the deterministic
health gate:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"

for pod in connect-0 schemaregistry-0 controlcenter-0 mtls-client
do
  kubectl -n "$MTLS_NAMESPACE" wait \
    --for=create "pod/$pod" --timeout=10m
  kubectl -n "$MTLS_NAMESPACE" wait \
    --for=condition=Ready "pod/$pod" --timeout=30m
done

production-mtls/02-security/scripts/health-gate.sh
```

The health gate requires exact replica counts, all five CFK resources in
`RUNNING`, no unavailable or under-replicated Kafka partitions, and a
responsive KRaft quorum. It also requires every CFK operator replica to be
Ready/Available and rejects Pod UID, readiness, or restart-count churn during
a 10-second stability window.

### 9.5 Optional NetworkPolicy

The supplied NetworkPolicy is intentionally not applied by default. It allows
same-namespace component traffic and ingress from the CFK operator, but a real
cluster may also require explicit source ranges for kubelet probes, ingress
controllers, monitoring, or load balancers. Review those platform-specific
paths first; an incomplete policy can make healthy TLS services appear down.

After that review:

```bash
kubectl apply \
  -f production-mtls/04-policies/network-policy.yaml

production-mtls/02-security/scripts/health-gate.sh
```

## 10. Phase F: prove that mTLS works

The focused [`required`/`requested` and certificate-failure test
matrix](MTLS-TEST-MATRIX.md) explains the expected principal and TLS outcome
for each scenario.

If this is a new terminal, restore the safety variables first:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
export GEN1="$(cat "$PKI_ROOT/generation-1.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
```

### 10.1 Positive and negative Kafka tests

```bash
production-mtls/02-security/scripts/verify-live-mtls.sh
```

The script performs three tests:

1. A client that trusts the CA and presents `CN=kafka-admin` can list topics.
2. A client that trusts the CA but presents no certificate is rejected.
3. A client presenting a certificate from an untrusted CA is rejected.

The two failures are expected. Together they prove that the listener requires
a client certificate signed by its trusted CA, not merely TLS encryption.

Confirm that every published Secret and one served endpoint per server
component still matches generation 1:

```bash
MIN_REMAINING_SECONDS=21600 \
  production-mtls/02-security/scripts/verify-live-generation.sh "$GEN1"
```

### 10.2 Inspect the certificate actually served by Kafka

```bash
kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- sh -ec '
  host=kafka.production-mtls.svc.cluster.local
  openssl s_client \
    -connect "$host:9071" \
    -servername "$host" \
    -verify_hostname "$host" \
    -verify_return_error \
    -cert /mnt/client/fullchain.pem \
    -key /mnt/client/privkey.pem \
    -CAfile /mnt/client/cacerts.pem \
    </dev/null 2>/dev/null |
  openssl x509 -noout -subject -issuer -serial -dates -fingerprint -sha256
'
```

### 10.3 Prove the KRaft controller listener also requires mTLS

```bash
kubectl -n "$MTLS_NAMESPACE" exec mtls-client -- sh -ec '
  host=kraftcontroller.production-mtls.svc.cluster.local
  positive=/tmp/kraft-positive.$$
  negative=/tmp/kraft-negative.$$
  trap '\''rm -f "$positive" "$negative"'\'' EXIT

  if ! timeout 20s openssl s_client -brief \
    -connect "$host:9074" \
    -servername "$host" \
    -verify_hostname "$host" \
    -verify_return_error \
    -cert /mnt/client/fullchain.pem \
    -key /mnt/client/privkey.pem \
    -CAfile /mnt/client/cacerts.pem \
    </dev/null >"$positive" 2>&1
  then
    cat "$positive"
    echo "ERROR: certificate-bearing KRaft client failed" >&2
    exit 1
  fi
  cat "$positive"

  set +e
  timeout 20s openssl s_client -brief \
    -connect "$host:9074" \
    -servername "$host" \
    -verify_hostname "$host" \
    -verify_return_error \
    -CAfile /mnt/client/cacerts.pem \
    </dev/null >"$negative" 2>&1
  status=$?
  set -e

  cat "$negative"
  test "$status" -ne 0 || {
    echo "ERROR: KRaft accepted a client with no certificate" >&2
    exit 1
  }
  grep -Eiq "certificate required|alert.*certificate|handshake failure|bad certificate" \
    "$negative" || {
      echo "ERROR: negative test failed for an unrelated reason" >&2
      exit 1
    }
'
```

The first handshake must succeed. The second must fail with a recognizable
client-certificate TLS alert. Checking only a piped server certificate is not
enough because a server can send its certificate before rejecting the client.

### 10.4 Inspect CFK's tracked Secret versions

CFK 3.2 and later records referenced Kafka and KRaft Secret versions in a CR
annotation:

```bash
kubectl -n "$MTLS_NAMESPACE" get kafka kafka \
  -o go-template='{{index .metadata.annotations "platform.confluent.io/tracked-secrets-versions"}}{{"\n"}}'

kubectl -n "$MTLS_NAMESPACE" get kraftcontroller kraftcontroller \
  -o go-template='{{index .metadata.annotations "platform.confluent.io/tracked-secrets-versions"}}{{"\n"}}'
```

## 11. Phase G: observe a two-day leaf rotation

Do this around hour 36, while generation 1 is still valid. That creates an
approximately 12-hour safety window.

### 11.1 Create generation 2 with the same CA

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
export GEN1="$(cat "$PKI_ROOT/generation-1.id")"

test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT" || {
  echo 'STOP: kubectl context differs from the original lab context.' >&2
  false
}

# Require every live Secret and one served endpoint per server component to
# match generation 1 and have at least six hours remaining before starting.
MIN_REMAINING_SECONDS=21600 \
  production-mtls/02-security/scripts/verify-live-generation.sh "$GEN1"
```

Both checks above must return exit code 0. Only then create generation 2:

```bash
export GEN2="generation-2-$(date -u +%Y%m%dT%H%M%SZ)"

production-mtls/02-security/scripts/generate-pki.sh "$GEN2"
production-mtls/02-security/scripts/inspect-generation.sh "$GEN2"

printf '%s\n' "$GEN2" > "$PKI_ROOT/generation-2.id"

cmp \
  "$PKI_ROOT/releases/$GEN1/kafka/cacerts.pem" \
  "$PKI_ROOT/releases/$GEN2/kafka/cacerts.pem"
```

`cmp` must produce no output and return exit code 0. The CA is unchanged, but
the leaf serial numbers and fingerprints must differ:

```bash
for generation in "$GEN1" "$GEN2"
do
  echo "$generation"
  openssl x509 \
    -in "$PKI_ROOT/releases/$generation/kafka/fullchain.pem" \
    -noout -serial -dates -fingerprint -sha256
done
```

### 11.2 Open observation terminals

In each observation terminal, restore and verify the target first:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
```

Terminal 1:

```bash
kubectl -n "$MTLS_NAMESPACE" get pod -w
```

Terminal 2:

```bash
kubectl -n "$MTLS_NAMESPACE" get events -w
```

Terminal 3:

```bash
kubectl -n "$MTLS_NAMESPACE" get \
  kafka,kraftcontroller,connect,schemaregistry,controlcenter -w
```

Record the initial UIDs and Secret versions:

```bash
kubectl -n "$MTLS_NAMESPACE" get pod \
  -o custom-columns='POD:.metadata.name,UID:.metadata.uid,READY:.status.containerStatuses[0].ready,RESTARTS:.status.containerStatuses[0].restartCount'

kubectl -n "$MTLS_NAMESPACE" get secret \
  tls-kraftcontroller tls-kafka tls-connect tls-schemaregistry tls-controlcenter \
  -o custom-columns='SECRET:.metadata.name,RESOURCE_VERSION:.metadata.resourceVersion'
```

### 11.3 Rotate one security boundary at a time

The same CA trusts both generations, so either leaf generation can communicate
during the rolling transition. Rotate KRaft and Kafka before their dependants:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
export GEN1="$(cat "$PKI_ROOT/generation-1.id")"
export GEN2="$(cat "$PKI_ROOT/generation-2.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"

# The default is one shared 20-minute budget per component. Increase it on a
# constrained laptop before starting, rather than while a roll is in progress.
export ROTATION_TIMEOUT_SECONDS=2700
```

```bash
production-mtls/02-security/scripts/rotate-component.sh \
  "$GEN2" kraftcontroller

production-mtls/02-security/scripts/verify-live-mtls.sh

production-mtls/02-security/scripts/rotate-component.sh \
  "$GEN2" kafka

production-mtls/02-security/scripts/verify-live-mtls.sh

production-mtls/02-security/scripts/rotate-component.sh \
  "$GEN2" connect

production-mtls/02-security/scripts/rotate-component.sh \
  "$GEN2" schemaregistry

production-mtls/02-security/scripts/rotate-component.sh \
  "$GEN2" controlcenter
```

For Kafka and KRaft, CFK detects the Secret `resourceVersion` change and
performs an operator-controlled roll with cluster-health and under-replicated
partition checks. You should see one Pod at a time receive a new UID. The PVCs
must keep the same UIDs and PV names. The rotation wrapper also runs its own
before/after health gates, verifies the tracked Secret version for Kafka and
KRaft, requires new Pod UIDs, and compares the live served serial to generation
2. It stops before rotating another component if any gate fails.

Update the standalone admin client last:

```bash
CONFIRM_ROTATION=yes \
  production-mtls/02-security/scripts/publish-secret.sh \
  "$GEN2" kafka-admin

kubectl -n "$MTLS_NAMESPACE" delete pod mtls-client
kubectl apply \
  -f production-mtls/05-workloads/mtls-client.yaml

production-mtls/02-security/scripts/verify-live-mtls.sh

MIN_REMAINING_SECONDS=21600 \
  production-mtls/02-security/scripts/verify-live-generation.sh "$GEN2"
```

### 11.4 Prove the live serial changed

Run the Kafka `openssl s_client` command from section 10.2 again. Its serial,
validity, and SHA-256 fingerprint must now match generation 2, not generation 1.

Also inspect:

```bash
kubectl -n "$MTLS_NAMESPACE" get pod,pvc -o wide

kubectl -n "$MTLS_NAMESPACE" get secret \
  tls-kraftcontroller tls-kafka tls-connect tls-schemaregistry tls-controlcenter \
  -o custom-columns='SECRET:.metadata.name,RESOURCE_VERSION:.metadata.resourceVersion'

kubectl -n "$MTLS_NAMESPACE" get kafka kafka \
  -o go-template='{{index .metadata.annotations "platform.confluent.io/tracked-secrets-versions"}}{{"\n"}}'
```

Expected observations:

- Secret `resourceVersion` values change.
- Component Pod UIDs change during the roll.
- PVC UIDs and PV bindings do not change.
- Kafka remains usable between controlled restarts when cluster health allows.
- The served certificate changes to generation 2.

## 12. Observe generation 1 expire safely

After generation 1 reaches its `notAfter` time, leave generation 2 active and
inspect the old certificate locally:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
export GEN1="$(cat "$PKI_ROOT/generation-1.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
```

```bash
openssl x509 \
  -in "$PKI_ROOT/releases/$GEN1/kafka/fullchain.pem" \
  -noout -subject -serial -dates

if openssl x509 \
  -in "$PKI_ROOT/releases/$GEN1/kafka/fullchain.pem" \
  -checkend 0 -noout
then
  echo 'Generation 1 is still valid.'
else
  echo 'Generation 1 is expired; generation 2 is already live.'
fi
```

Do not deliberately leave expired certificates on the live Kafka or KRaft
listeners. An expired server or client certificate can break quorum or broker
communication, and an unhealthy cluster may prevent a normal safe roll.

## 13. Control Center access

The generated Control Center certificate includes `localhost` and `127.0.0.1`
SANs specifically for this port-forward lab:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"

kubectl -n "$MTLS_NAMESPACE" port-forward \
  service/controlcenter 9021:9021
```

Open:

```text
https://localhost:9021
```

Your browser will trust it only after you import the lab CA certificate from
`$PKI_ROOT/ca/ca.pem` into an appropriate local trust store. Do not import the
CA private key.

## 14. Troubleshooting

For a new terminal, restore and verify the target before collecting evidence:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
```

### 14.1 General state and events

```bash
kubectl -n "$MTLS_NAMESPACE" get \
  kafka,kraftcontroller,connect,schemaregistry,controlcenter,pod,pvc

kubectl -n "$MTLS_NAMESPACE" get events \
  --sort-by=.metadata.creationTimestamp
```

### 14.2 Logs

```bash
kubectl -n "$MTLS_NAMESPACE" logs kafka-0 -c kafka --tail=200
kubectl -n "$MTLS_NAMESPACE" logs kraftcontroller-0 -c kraftcontroller --tail=200
kubectl -n "$MTLS_NAMESPACE" logs connect-0 -c connect --tail=200
kubectl -n "$MTLS_NAMESPACE" logs schemaregistry-0 -c schemaregistry --tail=200
kubectl -n "$MTLS_NAMESPACE" logs controlcenter-0 -c controlcenter --tail=200

kubectl -n cfk-system logs deployment/confluent-operator \
  -c confluent-operator --since=20m
```

Search without requiring `rg`:

```bash
kubectl -n "$MTLS_NAMESPACE" logs -l app=kafka \
  -c kafka --since=20m --prefix |
  grep -Ei 'ssl|tls|certificate|authentication|handshake|truststore|keystore'
```

### 14.3 Common failure meanings

| Symptom | Likely cause | Check |
|---|---|---|
| `strict decoding error` | Manifest field does not match installed CRD | `kubectl explain <kind>.<field>` and server dry-run |
| `certificate_unknown` | Peer does not trust the signer or chain is incomplete | Compare CA fingerprints and run `openssl verify` |
| `bad_certificate` / client certificate required | Client did not present a valid client certificate | Confirm `clientAuth`, private key, and dependency `type: mtls` |
| Hostname verification failure | Server SAN does not contain the contacted DNS name | Inspect SAN and the configured endpoint |
| Kafka cannot reach KRaft | Controller-side and broker-side auth/TLS differ | Compare both listener definitions and ports |
| KRaft fails on replication SSL files | Generated keystore is missing or Secret conversion failed | Inspect `/mnt/sslcerts` and init logs |
| Secret changes but no roll | Wrong Secret, JKS format, or Secret not tracked | Check CR references, resource version, and tracked-secret annotation |
| Pods remain `Pending` | Storage, CPU/memory, or scheduling constraints | `kubectl describe pod` and `kubectl describe pvc` |

Inspect the files CFK generated from the PEM KRaft Secret:

```bash
kubectl -n "$MTLS_NAMESPACE" exec kraftcontroller-0 \
  -c kraftcontroller -- \
  ls -la /mnt/sslcerts
```

Expected files include `keystore.p12`, `truststore.p12`, and
`jksPassword.txt`. Do not print the password file.

### 14.4 If a rotation fails

1. Stop rotating additional components.
2. Keep both generations and the CA files; do not delete the last known-good
   material.
3. Check CR status, events, operator logs, component logs, URPs, Secret resource
   versions, and served certificate serials.
4. Because both generations use the same CA, republishing the last known-good
   leaf Secret is a possible lab rollback, but it causes another roll. Do it
   only after identifying which component failed, and never republish an
   expired certificate. A still-valid but older generation requires the
   explicit lab override:

   ```bash
   export COMPONENT=kafka

   openssl x509 \
     -in "$PKI_ROOT/releases/$GEN1/$COMPONENT/fullchain.pem" \
     -checkend 3600 -noout

   ALLOW_STALE_CERTIFICATE=yes ALLOW_ROLLBACK=yes CONFIRM_ROTATION=yes \
     production-mtls/02-security/scripts/publish-secret.sh \
     "$GEN1" "$COMPONENT"
   ```

5. Do not force-delete Kafka or KRaft Pods to bypass CFK health checks.

## 15. Optional destructive cleanup

Do not run this section as part of rotation. Use it only when you intentionally
want to destroy the entire lab. First record the namespace's claims and PVs:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"

kubectl -n "$MTLS_NAMESPACE" get pvc \
  -o custom-columns='PVC:.metadata.name,PV:.spec.volumeName,STATUS:.status.phase,CLASS:.spec.storageClassName'
```

Deleting the namespace removes its Pods, CRs, Secrets, and PVC objects:

```bash
kubectl delete namespace "$MTLS_NAMESPACE" \
  --wait=true --timeout=20m
```

This lab uses a `Retain` reclaim policy. Its PV objects and node-local backing
data are therefore expected to remain `Released`; namespace deletion is not a
storage wipe. List only the relevant retained PVs by their old claim namespace:

```bash
kubectl get pv \
  -o custom-columns='PV:.metadata.name,PHASE:.status.phase,CLAIM_NAMESPACE:.spec.claimRef.namespace,CLAIM:.spec.claimRef.name,CLASS:.spec.storageClassName'
```

Delete a retained PV or its local backing directory only after you identify it
from the recorded mapping and explicitly decide that its Kafka data is no
longer needed. The scripts deliberately do not automate that irreversible
step. The shared `production-retain` StorageClass may still serve the existing
`production` environment and must not be deleted with this lab.

## 16. Important production differences

- Use an enterprise CA, cert-manager, Vault PKI, or another approved PKI rather
  than a locally stored lab CA.
- Enable Kubernetes Secret encryption at rest, narrowly scope Secret RBAC, and
  audit Secret access. Base64 encoding alone is not encryption.
- Use validity periods and renewal lead times that leave a meaningful overlap
  window. Monitor `notAfter` continuously.
- Back up CA state, serial state, certificate inventory, and renewal audit logs.
- Add Kafka ACLs or Confluent RBAC after authentication is stable.
- Use separate Kubernetes nodes and failure domains; set
  `oneReplicaPerNode: true` when at least three suitable nodes exist.
- Include real load-balancer DNS names and IPs in SANs before enabling external
  access.
- Consider separate server and client certificates where policy requires
  stricter role separation.
- Dynamic Kafka certificate loading is not enabled here. It applies only to
  eligible Kafka listener-level or Kafka REST service user-provided PEM
  certificates, not global component TLS, KRaft, or the other components. This
  lab intentionally uses visible rolling restarts.

## 17. Repository credential warning

The generated PKI is ignored and written outside Git. Separately, verify
whether any older runtime credential files are already tracked:

```bash
git ls-files production/02-security/runtime
```

`.gitignore` does not untrack an already committed secret or remove it from Git
history. If that command lists real credentials, rotate them and plan a
separate, reviewed history-remediation task. This runbook does not alter those
files.

## 18. Official references

- [Plan a CFK deployment and review unsupported in-place changes](https://docs.confluent.io/operator/current/co-plan.html#upgrades-and-updates)
- [Configure network encryption and user-provided certificates](https://docs.confluent.io/operator/current/co-network-encryption.html#provide-custom-tls-certificates)
- [Configure server-side and client-side mTLS for Kafka and KRaft](https://docs.confluent.io/operator/current/co-authenticate-kafka.html#mtls-authentication)
- [Configure Kafka and KRaft controller listeners consistently](https://docs.confluent.io/operator/current/co-configure-kraft.html)
- [Rotate user-provided certificates and inspect tracked Secrets](https://docs.confluent.io/operator/current/co-manage-certificates.html)
- [Confluent's KRaft mTLS example showing the generated PKCS#12 paths](https://github.com/confluentinc/confluent-kubernetes-examples/blob/9aa3bffeaa5eaaf5f34f80d8f66d4e293f33c3fd/migration/nonRBACToRBAC/mtlsOAuth/kafka-oauth-rbac.yaml#L16-L45)
