# Kafka on Docker Desktop — External Access via Load Balancers

A self-contained CFK lab: **3 Kafka brokers, 3 KRaft controllers, 2 Schema Registry replicas**,
no authentication and no TLS, running on Docker Desktop Kubernetes in the namespace
**`kafka-lb-lab`**, with a working LoadBalancer-based external access path for a producer
application running on your Mac.

Everything below was executed and verified on this machine. Where a number or an error
message appears, it is real output, not an illustration.

| | |
|---|---|
| Namespace | `kafka-lb-lab` (chosen to not collide with `cfk-system`, `confluent`, `oauth-mtls-lab`, `local-path-storage`) |
| Kubernetes | Docker Desktop, single node `desktop-control-plane`, v1.36.1 |
| CFK operator | 0.1718.10 (already installed in `cfk-system`, namespace-scoped) |
| Confluent Platform | cp-server 7.9.8 / cp-schema-registry 7.9.8 |
| Security | **none** — PLAINTEXT everywhere, by design for this lab |

---

## 1. Directory structure

```
external-access-lb/
├── README.md                          <- this file
├── 00-preflight/
│   └── preflight.sh                   verifies context, free host ports, LB support
├── 01-namespace/
│   └── namespace.yaml                 the kafka-lb-lab namespace
├── 02-operator/
│   └── operator-values.yaml           adds kafka-lb-lab to the operator watch list
├── 03-platform/
│   ├── kraftcontroller.yaml           3 KRaft controllers (metadata quorum)
│   ├── kafka.yaml                     3 brokers + staticForPortBasedRouting
│   └── schemaregistry.yaml            2 Schema Registry replicas
├── 04-external-access/
│   ├── kafka-external-lb.yaml         1 bootstrap LB + 3 per-broker LBs
│   └── schemaregistry-lb.yaml         1 LB across both SR replicas
├── 05-validation/
│   ├── topic.yaml                     'orders', 6 partitions x 3 replicas
│   ├── requirements.txt               confluent-kafka
│   ├── smoke_test.py                  full external-path proof
│   └── producer_app.py                the producer app from the scenario
└── 06-teardown/
    └── teardown.sh                    ordered cleanup (CRs before namespace)
```

Deploy order matters and is encoded in the numeric prefixes: controllers must exist
before brokers (Kafka depends on the KRaft quorum), and brokers before Schema Registry.

---

## 2. Execution steps

Run every command from the `external-access-lb/` directory, and pass **relative**
paths to `kubectl -f`.

> **This repo's path contains a comma** (`OneDrive-PsyncopateTechnologies,Inc`), and
> `kubectl -f` takes a *comma-separated list of files* — so it splits an absolute path in
> half and fails with `the path "..." does not exist`. Shell quoting does not help;
> kubectl does the splitting, not the shell. Reproduced:
>
> ```
> $ kubectl apply -f "$PWD/05-validation/topic.yaml" --dry-run=client
> the path "/Users/.../OneDrive-PsyncopateTechnologies" does not exist
> the path "Inc/cfk-basics-learning/.../topic.yaml" does not exist
>
> $ kubectl apply -f 05-validation/topic.yaml --dry-run=client
> kafkatopic.platform.confluent.io/orders unchanged (dry run)
> ```
>
> Every command below uses relative paths, and `06-teardown/teardown.sh` `cd`s to the lab
> root before deleting anything.

### Step 0 — Preflight

```bash
kubectl config use-context docker-desktop
./00-preflight/preflight.sh
```

This must print `PREFLIGHT PASSED`. It checks the four things that actually break this lab:
the kube context, that `kafka-lb-lab` does not already exist, that host ports
**9092–9095 and 8081** are free, and that a `LoadBalancer` Service actually gets an IP
instead of hanging in `<pending>`.

### Step 1 — Namespace

```bash
kubectl apply -f 01-namespace/namespace.yaml
```

### Step 2 — Put the namespace in the operator's watch list

The CFK operator on this machine runs **namespace-scoped** (`namespaced: true`), so it
ignores any namespace not in `namespaceList`. Without this step the CRs in step 3 are
accepted by the API server and then sit there forever with no controller acting on them.

```bash
helm upgrade confluent-operator confluentinc/confluent-for-kubernetes \
  --version 0.1718.10 -n cfk-system \
  -f 02-operator/operator-values.yaml --wait
```

`operator-values.yaml` is **additive** — it keeps `cfk-system`, `oauth-mtls-lab` and
`production-mtls` so other labs on this cluster keep reconciling.

### Step 3 — KRaft controllers (3)

```bash
kubectl apply -f 03-platform/kraftcontroller.yaml
kubectl wait --for=jsonpath='{.status.phase}'=RUNNING \
  kraftcontroller/kraftcontroller -n kafka-lb-lab --timeout=5m
```

Three replicas so the metadata Raft quorum survives losing one member (quorum = 2 of 3).

### Step 4 — Kafka brokers (3)

```bash
kubectl apply -f 03-platform/kafka.yaml
kubectl wait --for=jsonpath='{.status.phase}'=RUNNING \
  kafka/kafka -n kafka-lb-lab --timeout=8m
```

The external access block is the point of the whole lab:

```yaml
listeners:
  external:
    tls: { enabled: false }
    externalAccess:
      type: staticForPortBasedRouting
      staticForPortBasedRouting:
        host: 127.0.0.1
        portOffset: 9093
```

Verify what the brokers now tell external clients about themselves:

```bash
for i in 0 1 2; do
  kubectl exec -n kafka-lb-lab kafka-$i -c kafka -- \
    grep '^advertised.listeners' /opt/confluentinc/etc/kafka/kafka.properties
done
```

Verified output — note `portOffset + broker index`:

```
kafka-0: EXTERNAL://127.0.0.1:9093, INTERNAL://kafka-0.kafka.kafka-lb-lab.svc.cluster.local:9071, ...
kafka-1: EXTERNAL://127.0.0.1:9094, ...
kafka-2: EXTERNAL://127.0.0.1:9095, ...
```

### Step 5 — The LoadBalancers

CFK deliberately creates **no** Services in static mode. The operator says so itself:

```
msg="static port based routing enabled. no services will be created"
```

So we supply them:

```bash
kubectl apply -f 04-external-access/kafka-external-lb.yaml
kubectl get svc -n kafka-lb-lab --field-selector spec.type=LoadBalancer
```

All five must show an `EXTERNAL-IP`, none `<pending>`:

```
kafka-bootstrap-lb   LoadBalancer   172.18.0.6   9092:31472/TCP
kafka-0-lb           LoadBalancer   172.18.0.5   9093:32308/TCP
kafka-1-lb           LoadBalancer   172.18.0.8   9094:32621/TCP
kafka-2-lb           LoadBalancer   172.18.0.7   9095:31972/TCP
```

> The `EXTERNAL-IP` column shows `172.18.x.x` — **that address is not reachable from macOS**.
> Docker Desktop publishes each LoadBalancer on `127.0.0.1:<port>` instead. Verified:
> `curl 172.18.0.5:8099` times out, `curl localhost:8099` returns HTTP 200.

### Step 6 — Schema Registry (2) and its LB

```bash
kubectl apply -f 03-platform/schemaregistry.yaml
kubectl wait --for=jsonpath='{.status.phase}'=RUNNING \
  schemaregistry/schemaregistry -n kafka-lb-lab --timeout=5m
kubectl apply -f 04-external-access/schemaregistry-lb.yaml
```

### Step 7 — Topic

```bash
kubectl apply -f 05-validation/topic.yaml
kubectl get kafkatopic -n kafka-lb-lab
```

6 partitions over 3 brokers, so a producer is forced to talk to **every** broker — which
is what actually exercises the per-broker LoadBalancers.

### Step 8 — Prove the external path works

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r 05-validation/requirements.txt
python 05-validation/smoke_test.py
```

Verified result:

```
brokers advertised back to this external client:
   broker 0 -> 127.0.0.1:9093
   broker 1 -> 127.0.0.1:9094
   broker 2 -> 127.0.0.1:9095

delivered : 60/60      errors : 0
per-partition counts : {0:10, 1:11, 2:10, 3:9, 4:8, 5:12}
partitions written   : 6/6
consumed  : 60/60
registered schema id : 1
ALL CHECKS PASSED
```

### Step 9 — Run the producer application

```bash
python 05-validation/producer_app.py 25 30    # 25 msg/s for 30s
```

Verified: `delivered=200  failed=0`.

### Step 10 — Final state

```
NAME                READY   STATUS
kafka-0/1/2         1/1     Running     3 brokers
kraftcontroller-0/1/2 1/1   Running     3 controllers
schemaregistry-0/1  1/1     Running     2 schema registries
```

---

## 3. Port map

| Host endpoint | Backend | Balances? |
|---|---|---|
| `127.0.0.1:9092` | any broker | **yes** — bootstrap only |
| `127.0.0.1:9093` | `kafka-0` **only** | no — pinned |
| `127.0.0.1:9094` | `kafka-1` **only** | no — pinned |
| `127.0.0.1:9095` | `kafka-2` **only** | no — pinned |
| `127.0.0.1:8081` | either SR replica | **yes** |

Internal ports never leave the cluster: `9071` internal, `9072` replication, `9074` controller.

---

## 4. How to design for load balancers

### The thing that makes Kafka different

A normal stateless service behind an LB looks like this — one VIP, N interchangeable
backends, round-robin, done. **Kafka is not that**, and this is the single idea the whole
design follows from:

> Every partition has exactly **one leader broker**. All writes for that partition must go
> to that specific broker. A client that reaches any other broker is told
> `NOT_LEADER_OR_FOLLOWER` and has to retry.

So a Kafka client does not want to be load balanced. It wants to be **routed** — to one
named broker it has chosen deliberately.

### The two-phase connection

```mermaid
sequenceDiagram
    participant P as Producer (your Mac)
    participant B as bootstrap LB :9092
    participant K0 as kafka-0 LB :9093
    participant K1 as kafka-1 LB :9094

    Note over P,B: PHASE 1 - discovery (balanced)
    P->>B: Metadata request
    B-->>P: brokers = 127.0.0.1:9093/9094/9095<br/>p2,p4 leader=broker0 ... 
    Note over P,K1: PHASE 2 - data (pinned, LB is bypassed as a balancer)
    P->>K0: Produce p2, p4
    P->>K1: Produce p0, p5
```

Phase 1 hits the bootstrap LB **once**. What comes back is `advertised.listeners`. From
that moment the client only ever dials the per-broker addresses. This means:

- The bootstrap LB is the only true load balancer in the design. It can round-robin freely
  because any broker can answer a metadata request.
- The per-broker "load balancers" are not balancing anything. They are **1:1 TCP proxies**
  that exist purely to give each broker a stable, externally reachable address.
- **`advertised.listeners` is the contract.** The LB topology must match it exactly. If the
  brokers advertise an address the client cannot reach, the client connects to bootstrap
  successfully and then fails on every produce — the classic "it connects but nothing works".

### Choosing a routing strategy

You need N+1 externally distinguishable endpoints for N brokers. There are three ways to
distinguish them, and your environment decides which is available:

| Strategy | Distinguisher | CFK `externalAccess.type` | Use when |
|---|---|---|---|
| **Port-based** | one host, N ports | `staticForPortBasedRouting` | one IP only — Docker Desktop, on-prem VIP, dev |
| **Host-based** | N DNS names, one port | `loadBalancer`, `staticForHostBasedRouting`, `route` | cloud with DNS + one LB per broker |
| **IP-based** | N IPs, one port | `loadBalancer` | cloud/MetalLB with an address pool |

**On Docker Desktop only port-based works**, and here is the measured reason:

```
$ kubectl expose ... --type=LoadBalancer --port=9092 --name=lb-a
$ kubectl expose ... --type=LoadBalancer --port=9092 --name=lb-b

lb-a   LoadBalancer   172.18.0.6    9092:31056/TCP
lb-b   LoadBalancer   <pending>     9092:31772/TCP     <-- forever
```

Every LoadBalancer lands on `127.0.0.1`, so **two Services cannot share a host port**.
CFK's default `loadBalancer` mode gives the bootstrap and all three brokers the *same*
port 9092 on *different* DNS names — on this machine three of those four Services would
sit in `<pending>` permanently. That is why this lab uses `staticForPortBasedRouting`.

NodePort is not an escape hatch either — it is unreachable from macOS entirely:

```
nodePort=31382
localhost:31382  -> failed
172.18.0.4:31382 -> failed
```

### What changes in a real cloud

The shape stays identical; only the distinguisher changes. On EKS/AKS/GKE you would use
`externalAccess.type: loadBalancer` with a `domain`, and CFK creates the bootstrap and
per-broker Services for you, each getting its own cloud LB and DNS name on port 9092.
Then:

- Use an **L4 / TCP** load balancer (NLB, Azure LB, GCP TCP LB). Never an L7/HTTP LB or
  Ingress — Kafka is a stateful binary protocol over long-lived TCP, not request/response HTTP.
- Budget for **N+1 load balancers**. Three brokers means four LBs.
- Set `externalTrafficPolicy: Local` on the per-broker Services to avoid a pointless
  second kube-proxy hop and to preserve the client source IP.
- Point DNS at the LBs and make sure `domain` matches, because that is what ends up in
  `advertised.listeners` and, once you enable TLS, what hostname verification checks
  against the certificate SANs.

---

## 5. Caveats of using load balancers with Kafka

### Protocol-level — these bite hardest

**1. A per-broker LB must not load balance.** This is the one people get wrong. Demonstrated
on this cluster by repointing `kafka-1-lb` at all three brokers instead of just `kafka-1`:

```
delivered=42  FAILED=18
failure reasons:  18 x _MSG_TIMED_OUT
failed partitions: [2, 4]
```

Partitions 2 and 4 were exactly the two partitions led by broker-1. Everything led by the
other brokers was fine. Two thirds of connections to port 9094 landed on the wrong broker,
and the client retried until `message.timeout.ms` expired. Restoring the one-pod selector
returned it to `delivered=60 failed=0`. **Selector must be
`statefulset.kubernetes.io/pod-name: kafka-N`, never `app: kafka`.**

**2. Never put an L7 / HTTP load balancer in front.** Kafka speaks a binary protocol over
long-lived connections. An ALB, Ingress, or HTTP proxy will mangle or reject it.

**3. `advertised.listeners` must match the LB topology exactly.** Symptom of a mismatch:
bootstrap succeeds, metadata returns, then every produce/fetch times out. Always verify
with the `grep advertised.listeners` command from step 4 rather than assuming.

**4. Clients must reach *every* broker endpoint, not just bootstrap.** A firewall that opens
only 9092 produces exactly the same symptom as #3.

### Operational

**5. Idle timeouts silently kill connections.** Cloud LBs drop idle TCP flows — AWS NLB at
350s, Azure LB at 4 minutes by default. A low-traffic producer that pauses will find its
connection has been reaped and fail on the next send. Mitigate on the client
(`connections.max.idle.ms` *below* the LB timeout, `socket.keepalive.enable=true` — both
set in `producer_app.py`) and raise the LB idle timeout where you can.

**6. LB health checks cannot see leadership.** A TCP health check only proves the port is
open. A broker can be alive, pass the check, and still not be the leader for the partition
a client wants. Health checks keep dead brokers out; they do not make routing correct.

**7. Changing `externalAccess` does not restart the brokers.** Verified: after editing
`host` from `localhost` to `127.0.0.1`, the operator updated the `kafka-init-config`
ConfigMap but the StatefulSet stayed at `generation=1` and the pods kept the old
`advertised.listeners` on disk. The init container only renders `kafka.properties` at pod
start, so you must roll manually:

```bash
kubectl rollout restart statefulset kafka -n kafka-lb-lab
kubectl rollout status  statefulset kafka -n kafka-lb-lab
```

**8. Scaling brokers is not just `replicas: 4`.** Each new broker needs a new LB, a new
port or DNS name, possibly a firewall rule, and a client-visible config change.

**9. Leadership skews after a roll.** Right after the broker restart in step 4, leadership
was `{broker1: [2,4], broker2: [0,1,3,5]}` — broker-0 led nothing, so its LB carried no
write traffic at all. Leader election does not rebalance on its own; run
`kafka-leader-election` or enable auto-rebalancing if even LB utilisation matters.

**10. Consumer group churn on LB blips.** A dropped connection through the LB can look like
a failed heartbeat and trigger a group rebalance, which stops consumption for everyone in
the group.

### Cost and performance

**11. N+1 load balancers, each billed.** Plus, in cloud, per-GB data processing charges on
every byte of Kafka traffic — which for a high-throughput topic is the dominant line item.

**12. Cross-AZ traffic.** An LB is not locality-aware. It will happily route a client to a
broker in another AZ and you pay inter-AZ egress on all of it.

**13. Extra latency and a throughput ceiling.** Every hop adds latency, and the LB itself
becomes a bandwidth bottleneck and a failure domain in front of an otherwise
horizontally-scaled cluster.

**14. Source IP is lost** unless you set `externalTrafficPolicy: Local` or enable the PROXY
protocol — which breaks IP-based ACLs and makes audit logs show LB addresses.

### Docker Desktop specific

**15. One IP for everything.** All LoadBalancers bind `127.0.0.1`, so ports must be unique
across *every* Service on the machine — including other labs. Check with `lsof -nP -iTCP:<port> -sTCP:LISTEN`.

**16. The `EXTERNAL-IP` column lies.** It shows `172.18.x.x`, which is inside the Docker VM
and unreachable from macOS. Use `127.0.0.1:<port>`.

**17. Use `127.0.0.1`, not `localhost`, as the advertised host.** macOS resolves `localhost`
to `::1` first but Docker Desktop binds IPv4 only, so every client wasted a failed IPv6
connect per broker:

```
%3|FAIL|rdkafka#producer-2| localhost:9094/1: Connect to ipv6#[::1]:9094 failed: Connection refused
```

It still worked via IPv4 fallback, but it is noise and latency on every connection.
Switching the advertised host to `127.0.0.1` eliminated it entirely.

**18. `advertised.listeners` of `127.0.0.1` only works for clients on the Mac itself.** A
containerised producer would need host networking, or a different advertised host.

**19. Not a production topology.** Single node, so `oneReplicaPerNode: false` and
`replicas: 3` gives you three brokers with **no real fault tolerance** — one node dies and
all three go with it.

**20. A `<pending>` LoadBalancer will block namespace deletion.** Follow-on effect of #15,
hit for real in this lab. A Service that never gets provisioned keeps its
`service.kubernetes.io/load-balancer-cleanup` finalizer forever, because the controller
that would remove it never adopted the Service. Deleting the namespace then hangs in
`Terminating` indefinitely:

```
NamespaceFinalizersRemaining=True :: service.kubernetes.io/load-balancer-cleanup in 1 resource instances
```

Fix — clear the finalizer, and the namespace finishes deleting on its own:

```bash
kubectl patch svc <svc> -n <ns> --type=json -p '[{"op":"remove","path":"/metadata/finalizers"}]'
```

### Security

**21. This lab is wide open.** PLAINTEXT, no authentication, no authorization, bound to
`127.0.0.1`. That last part is the only thing containing it. The moment you change the
advertised host to a routable address you have published an unauthenticated Kafka cluster.
Add TLS + SASL before exposing it anywhere, and note that TLS makes the LB design *stricter* —
hostname verification means the advertised name must appear in the certificate SANs, which
usually pushes you from port-based to host-based routing.

---

## 6. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Service stuck `<pending>` | host port already taken | pick another port; `lsof -nP -iTCP:<port> -sTCP:LISTEN` |
| CRs applied but no pods | namespace not in operator watch list | step 2 |
| Bootstrap connects, produce times out | `advertised.listeners` ≠ LB topology | compare step 4 output with the port map |
| Config change had no effect | operator updated the ConfigMap but did not roll | `kubectl rollout restart sts kafka -n kafka-lb-lab` |
| `NOT_LEADER_OR_FOLLOWER` / timeouts on some partitions | a per-broker LB is round-robining | selector must be `statefulset.kubernetes.io/pod-name` |
| `Connect to ipv6#[::1]` errors | advertised host is `localhost` | use `127.0.0.1` |
| `unknown field "spec.partitions"` | wrong CRD field | `KafkaTopic` uses `partitionCount` |
| `unknown field "spec.tls.enabled"` | wrong CRD field | `SchemaRegistry` has no top-level `tls.enabled` |
| Namespace hangs `Terminating`, only a Service left | `<pending>` LB kept its `load-balancer-cleanup` finalizer | remove the finalizer (caveat 20) |
| `the path "..." does not exist` on a path that exists | path contains a comma; `kubectl -f` splits on commas | `cd` to the lab root, use relative `-f` paths |
| PVCs stuck `Terminating` | pods still mount them (`pvc-protection`) | delete the CRs first; PVCs finalize once pods drain |

Namespace stuck `Terminating` is caused by deleting the namespace while CFK finalizers are
still on the CRs and no operator is watching. Delete CRs first — `06-teardown/teardown.sh`
does this in the right order. (There is already a `confluent` namespace on this machine
stuck this way from an earlier lab.)

---

## 7. Teardown

```bash
./06-teardown/teardown.sh
```

Deletes CRs → LB Services → PVCs → namespace, in that order.
