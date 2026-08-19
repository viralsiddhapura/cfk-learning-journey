# Why certificate rotation replaces Pods

This guide explains why Confluent for Kubernetes (CFK) normally replaces Pods
during certificate rotation, and how that behavior differs from the optional
dynamic Kafka certificate-update feature.

## Direct answer

- With the normal CFK certificate-rotation path, a component Pod is deleted and
  a new Pod object is created with the same StatefulSet name and ordinal.
- The replacement Pod receives a new UID, new containers, and a new JVM, but it
  normally reuses the same PVC and stable network identity.
- CFK replaces Pods because updating a Kubernetes Secret file does not, by
  itself, guarantee that an already-running application has loaded and started
  using the new certificate.
- CFK therefore performs a controlled restart so that every process starts with
  the intended certificate and generated TLS configuration.
- When dynamic Kafka certificate updates are enabled correctly, a later update
  to a supported listener-level certificate does **not** roll Kafka and does
  **not** create replacement Kafka Pods.
- Kafka **does roll once when dynamic updates are first enabled**.

## 1. What “Pod replacement” means

A StatefulSet gives a broker a stable ordinal identity, such as `kafka-0`.
During a rolling restart, Kubernetes does not modify the existing Pod into a
new Pod. It terminates the old Pod object and creates another Pod object with
the same name.

| Property | Before replacement | After replacement |
|---|---|---|
| Pod name | `kafka-0` | `kafka-0` |
| StatefulSet ordinal | `0` | `0` |
| Pod UID | Old UID | New UID |
| Containers and JVM | Old processes | New processes |
| Mounted certificate | Old process was using the old certificate | New process starts with the new certificate |
| PVC and PV | Existing broker storage | Same claim and backing volume normally remain attached |
| Service DNS | Stable Kafka DNS identity | Same stable DNS identity |

The Pod is new, but the logical broker identity and persistent storage are
preserved. This is why replacing `kafka-0` normally does not copy all Kafka
data from the deleted Pod: the replacement mounts the existing PVC.

## 2. Why changing the Secret alone is not enough

Kubernetes can eventually refresh files in a mounted Secret volume. That only
changes files on the Pod filesystem; it does not prove that the running Kafka
or Java process has reloaded them.

A running component may already have these items in memory:

- its private key;
- its certificate chain;
- its truststore;
- an initialized Java `SSLContext`;
- established TLS connections;
- TLS configuration generated from the source PEM Secret.

Without a supported dynamic-reload mechanism, the safe and deterministic way
to activate the new material is to start a new process. Recreating the Pod also
reruns its init container, remounts the current Secrets, regenerates required
keystore or truststore material, and starts the component with one consistent
configuration generation.

For Kafka and KRaft, a restart must also protect distributed-system health.
CFK therefore performs an operator-controlled, partitioned roll rather than
restarting every replica at once.

## 3. Default CFK rotation flow

For a referenced user-provided PEM Secret, the normal flow is:

1. An administrator updates the certificate Secret.
2. The Kubernetes API Server stores the new data and gives the Secret a new
   `resourceVersion`.
3. CFK detects the changed tracked Secret during reconciliation.
4. CFK marks a rolling restart as required and updates the managed StatefulSet
   revision and rolling partition.
5. CFK allows one replica to restart.
6. The StatefulSet controller terminates that old Pod and creates the same
   ordinal again as a new Pod object.
7. Kubelet mounts the current Secret and the existing PVC into the new Pod.
8. The init container prepares configuration, and the main component process
   starts with the new TLS material.
9. CFK waits for readiness and performs its Kafka/KRaft health checks before
   allowing the next replica to restart.
10. The process repeats until every intended replica uses the new generation.

For a three-replica StatefulSet, the partition commonly progresses through the
ordinals one at a time. A single `kubectl rollout status` message can describe
only the current partition stage; it is not sufficient evidence that all three
Pods have already received new UIDs.

The official CFK certificate-management documentation states that, starting
with CFK 3.2, changes to Secrets referenced by Kafka and KRaft are tracked and
handled through an operator-controlled roll with under-replicated partition
and cluster-health checks.

## 4. Dynamic Kafka certificate update

Dynamic loading lets a running Kafka process activate an eligible replacement
certificate without recreating the Kafka Pods.

### Supported scope

The current CFK documentation limits this feature to certificates that are:

- used by the Kafka CR;
- stored in a Kubernetes Secret through `secretRef`;
- PEM formatted; and
- configured at an individual Kafka listener or Kafka REST service level.

A listener-level example has this shape:

```yaml
spec:
  listeners:
    internal:
      tls:
        enabled: true
        secretRef: tls-kafka-internal
```

This is only an illustration of the certificate location, not a complete Kafka
configuration.

### Unsupported scope

Dynamic loading does not apply to:

- Kafka's global `spec.tls.secretRef` certificate;
- auto-generated certificates;
- JKS or Vault/directory-path certificate input;
- KRaft controller certificates;
- Connect, Schema Registry, Control Center, or other component certificates;
- a Kafka internal listener using OAuth or bearer authentication.

Those certificate changes still use their normal component rolling behavior.

### Required preparation

Before dynamic loading can be used, the official procedure requires:

1. a Kafka password-encoder Secret;
2. the `_confluent-operator` topic;
3. the Kafka annotation
   `platform.confluent.io/enable-dynamic-configs="true"`; and
4. a forced reconciliation using
   `platform.confluent.io/force-reconcile="true"`.

The Kafka cluster rolls once when this feature is first enabled. That initial
roll prepares the brokers for dynamic configuration. After it finishes, a
subsequent supported listener-level certificate rotation is applied to the
running Kafka processes without a Kafka roll.

Verify a dynamically loaded certificate with a **new TLS connection** and the
new certificate serial or fingerprint. Checking only the Secret proves what
Kubernetes stores, not what Kafka is currently serving.

## 5. Comparison

| Question | Normal Secret rotation | Dynamic Kafka update |
|---|---|---|
| What activates the new certificate? | A newly started component process | The running Kafka process reloads eligible listener TLS material |
| Are Kafka Pods replaced? | Yes, one at a time | Once during initial enablement; no for later eligible rotations |
| Do Pod UIDs change? | Yes | No for an eligible rotation alone |
| Does the PVC change? | No; the replacement Pod normally reuses it | No Pod or PVC remount occurs |
| Is it available for global Kafka TLS? | Yes, through a roll | No |
| Is it available for KRaft? | KRaft uses a controlled roll | No |
| Is it available for other Confluent components? | They use their normal roll | No |
| Main benefit | Simple, general, deterministic activation | Avoids Kafka broker restarts during supported listener-certificate rotations |
| Main cost | Sequential broker/component restarts | Extra prerequisites and narrower certificate placement |

Dynamic loading avoids only the restart caused by an **eligible certificate
change**. An unrelated Kafka specification, image, configuration, or Secret
change can still require a rolling restart.

## 6. What this means for the current `production-mtls` lab

The current Kafka manifest uses the global component certificate:

```yaml
spec:
  tls:
    secretRef: tls-kafka
```

The listener sections enable TLS but do not define their own listener-level
`secretRef`. Therefore, the current `tls-kafka` rotation is **not eligible** for
dynamic loading. Updating it correctly triggers the CFK-controlled Kafka Pod
roll observed in this lab.

Merely adding the dynamic-update annotation would not make the global Secret
dynamically reloadable. The TLS design would first need to be deliberately
refactored to supported listener-level PEM Secrets and the documented
prerequisites. Enabling the feature would itself cause one Kafka roll.

Even after that change:

- `tls-kraftcontroller` rotations would still replace KRaft Pods;
- `tls-connect`, `tls-schemaregistry`, and `tls-controlcenter` rotations would
  still replace their Pods; and
- any global Kafka certificate still used as an outbound client identity would
  remain outside the listener-level dynamic-update scope.

Do not suppress a required TLS roll merely by excluding a certificate Secret
from CFK tracking. That can leave the Kubernetes Secret and the certificate
actually loaded by the process at different generations.

## 7. How to observe the difference

Capture the Kafka Pod UIDs before a rotation:

```bash
kubectl -n production-mtls get pod \
  -l type=kafka \
  -o custom-columns='NAME:.metadata.name,UID:.metadata.uid,READY:.status.containerStatuses[0].ready,REVISION:.metadata.labels.controller-revision-hash'
```

Watch the normal rolling path:

```bash
kubectl -n production-mtls get pod -l type=kafka -w
```

Inspect the rolling partition and revision:

```bash
kubectl -n production-mtls get statefulset kafka \
  -o custom-columns='PARTITION:.spec.updateStrategy.rollingUpdate.partition,REPLICAS:.spec.replicas,UPDATED:.status.updatedReplicas,READY:.status.readyReplicas,CURRENT:.status.currentRevision,TARGET:.status.updateRevision'
```

After a normal rotation, the Pod names should be unchanged and their UIDs
should be different. After a supported dynamic rotation, the UIDs should remain
unchanged, while a fresh TLS handshake should show the new certificate serial.

In both approaches, certificate validity, SANs, key matching, trust-chain
overlap, component health, and the certificate actually served on the network
must still be verified.

## 8. Practical choice

Use the normal controlled roll when:

- rotating KRaft or any non-Kafka component;
- using a global Kafka component certificate;
- simplicity and broad support are more important than avoiding broker
  restarts; or
- practicing visible rolling behavior in this lab.

Consider dynamic Kafka loading when:

- Kafka broker restarts during listener-certificate rotation have a material
  operational cost;
- the listener design can use separate listener-level PEM Secrets;
- all documented prerequisites are supported and maintained; and
- the behavior has first been tested in a production-like lower environment.

Dynamic loading reduces disruption, but it does not replace certificate-expiry
monitoring, staged CA rotation, overlap windows, health validation, or rollback
planning.

## Official references

- [Enable dynamic Kafka certificate update](https://docs.confluent.io/operator/current/co-network-encryption.html#enable-dynamic-kafka-certificate-update)
- [Manage TLS certificates and safe Secret-driven rolling restarts](https://docs.confluent.io/operator/current/co-manage-certificates.html)
- [CFK dynamic-configuration annotation and authentication limitation](https://docs.confluent.io/operator/current/co-configure-misc.html)
- [Manage the Kafka password-encoder Secret](https://docs.confluent.io/operator/current/co-password-encoder-secret.html)

