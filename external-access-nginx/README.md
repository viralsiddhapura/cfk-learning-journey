# Kafka external access through ingress-nginx

This lab deploys a three-broker, KRaft-based Confluent Platform cluster with
Confluent for Kubernetes (CFK), then exposes Kafka to a client on the Docker
Desktop host through one community `ingress-nginx` controller. Kafka uses raw
TCP port routing:

- `127.0.0.1:9092` is the bootstrap endpoint;
- `127.0.0.1:9093` is pinned to broker 0;
- `127.0.0.1:9094` is pinned to broker 1;
- `127.0.0.1:9095` is pinned to broker 2.

An optional Control Center (Legacy) deployment is exposed separately through a
normal HTTP Ingress at <http://controlcenter.localhost>. It can be used to
inspect the `orders` topic while the external producer is running.

> [!CAUTION]
> This is an intentionally insecure, local learning environment. Kafka is
> PLAINTEXT with no authentication or authorization. Control Center uses HTTP
> with no login. The cluster is single-node and the ingress controller is
> retired software. Do not publish these ports on a routable interface and do
> not adapt this topology for production without replacing the controller and
> designing TLS, authentication, authorization, certificates, DNS, network
> policy, capacity, and failure isolation.

## Important compatibility warning

This lab deliberately demonstrates the community Kubernetes
`kubernetes/ingress-nginx` project because its TCP services feature makes the
Kafka routing model easy to see. That project was retired in March 2026. Its
repository is archived and it receives no new releases, bug fixes, or security
patches. This is **not** the separately maintained F5 NGINX Ingress Controller.

The lab pins the final community release:

| Item | Pinned or observed version | Compatibility status |
|---|---:|---|
| ingress-nginx Helm chart | `4.15.1` | final chart |
| ingress-nginx controller | `v1.15.1` | final controller |
| Published Kubernetes test matrix | `1.31` through `1.35` | final tested range |
| Docker Desktop Kubernetes | `1.36.1` | **outside** that range |
| CFK Helm chart | `0.1718.10` | existing shared installation |
| CFK init container | `3.3.0` | used by the component CRs |
| Confluent Platform | `7.9.8` | Kafka, KRaft, and optional legacy Control Center |

Kubernetes `1.36.1` is beyond ingress-nginx's last published end-to-end test
matrix. The chart may install, but this repository cannot claim upstream
support or compatibility. If installation or admission fails, use a Kubernetes
`1.35` lab cluster or replace ingress-nginx with a maintained controller or
Gateway API implementation that supports Kafka's raw TCP routing. Do not
disable Kubernetes validation or weaken cluster security to force the retired
chart to run.

The Kubernetes Steering and Security Response Committees explicitly recommend
migrating away from ingress-nginx. See [Authoritative references](#authoritative-references)
before using this lab.

### Confluent trial license

These manifests do not configure a Confluent license key. Confluent documents
a 30-day trial period without a key; after that, the Confluent components
require appropriate licenses. Treat this as a time-limited learning deployment
and configure licensing before any longer-lived use.

## What the lab creates

| Resource | Namespace | Purpose |
|---|---|---|
| Existing CFK operator | `cfk-system` | Reconciles the Confluent custom resources |
| 3 KRaft controllers | `kafka-nginx-lab` | Kafka metadata quorum |
| 3 Kafka brokers | `kafka-nginx-lab` | Data plane and partition leaders |
| `kafka-bootstrap` Service | `kafka-nginx-lab` | Lets any broker answer the initial metadata request |
| ingress-nginx controller | `ingress-nginx` | One external LoadBalancer with TCP ports `9092–9095` |
| `orders` topic | `kafka-nginx-lab` | 6 partitions, replication factor 3, minimum ISR 2 |
| Optional Control Center | `kafka-nginx-lab` | Browser-based topic inspection |

The namespace `kafka-lb-lab` belongs to the older LoadBalancer lab and is not
reused. Before starting, this should report `NotFound`:

```bash
kubectl get namespace kafka-lb-lab
```

If it still exists, clean it through the older lab's ordered teardown rather
than deleting its namespace first; CFK custom resources and LoadBalancer
Services can otherwise leave finalizers behind.

### Alignment with Confluent's official example

The networking layer is traceable to Confluent's official
`external-access-static-port-based` example. Its bootstrap Service contract is
adapted to this namespace, including the Confluent metadata, broker selector,
port, Service type, and session affinity. The reviewed upstream commit and
every local delta are recorded in
[`04-ingress-nginx/README.md`](04-ingress-nginx/README.md).

The upstream file named `ingress-service-portbased.yaml` is an HTTP Ingress
with four identical paths. It cannot implement Kafka's binary, destination-port
routing. The upstream README's Helm `tcp.*` settings are the part that actually
routes Kafka; this lab expresses their modern equivalent in
`04-ingress-nginx/values.yaml`. The ineffective HTTP object is intentionally
not copied. This is a functional adaptation, not blind file parity.

## Architecture

```mermaid
flowchart LR
    subgraph Host[Docker Desktop host]
        P[External Python client]
        B[Browser]
    end

    subgraph Ingress[ingress-nginx namespace]
        LB[One LoadBalancer Service\n80, 9092-9095]
        TCP[NGINX stream/TCP routing]
        HTTP[NGINX HTTP routing]
    end

    subgraph KafkaNS[kafka-nginx-lab namespace]
        BS[kafka-bootstrap:9092]
        S0[kafka-0-internal:9092]
        S1[kafka-1-internal:9092]
        S2[kafka-2-internal:9092]
        K0[(kafka-0)]
        K1[(kafka-1)]
        K2[(kafka-2)]
        C3[Control Center:9021]
        IS[kafka internal service:9071]
    end

    P -->|127.0.0.1:9092-9095| LB
    LB --> TCP
    TCP -->|9092| BS
    TCP -->|9093| S0 --> K0
    TCP -->|9094| S1 --> K1
    TCP -->|9095| S2 --> K2
    BS --> K0
    BS --> K1
    BS --> K2

    B -->|HTTP host controlcenter.localhost| LB
    LB --> HTTP --> C3
    C3 -->|internal PLAINTEXT 9071| IS
    IS --> K0
    IS --> K1
    IS --> K2
```

### Why Kafka needs four TCP routes

A Kafka client uses two connection phases:

1. It connects to the bootstrap endpoint at `127.0.0.1:9092` and asks any
   broker for cluster metadata.
2. The response contains each broker's `advertised.listeners` address and the
   leader for every partition. The client then connects directly to the leader
   broker for each produce or fetch request.

With the configured CFK listener, broker metadata contains:

```text
broker 0 -> 127.0.0.1:9093
broker 1 -> 127.0.0.1:9094
broker 2 -> 127.0.0.1:9095
```

The bootstrap route may balance across all brokers because any healthy broker
can answer a metadata request. Each data route must be pinned to the matching
broker. If NGINX sent port `9094` to broker 0 or broker 2, the client would be
connected to the wrong broker for partitions led by broker 1.

This is why the lab uses the ingress-nginx **TCP services** map. Kafka is not
sent through a Kubernetes HTTP `Ingress`, HTTP path routing, TLS termination,
or an NGINX HTTP upstream. Only Control Center uses an ordinary HTTP Ingress.

## Port map

| Host endpoint | NGINX upstream | Final destination | Role |
|---|---|---|---|
| `http://controlcenter.localhost:80` | Control Center HTTP Ingress | `controlcenter:9021` | Optional UI |
| `127.0.0.1:9092` | `kafka-bootstrap:9092` | Any Kafka broker's external listener | Bootstrap only |
| `127.0.0.1:9093` | `kafka-0-internal:9092` | `kafka-0` | Broker 0 data route |
| `127.0.0.1:9094` | `kafka-1-internal:9092` | `kafka-1` | Broker 1 data route |
| `127.0.0.1:9095` | `kafka-2-internal:9092` | `kafka-2` | Broker 2 data route |
| Cluster-only `kafka:9071` | None | All Kafka brokers | Internal clients such as Control Center |

HTTPS is disabled in the controller values, so this lab does not expose port
`443`.

## Directory structure

```text
external-access-nginx/
├── README.md
├── 00-preflight/
│   └── preflight.sh
├── 01-namespaces/
│   └── namespaces.yaml
├── 02-operator/
│   ├── README.md
│   └── manage-watch-scope.sh
├── 03-platform/
│   ├── kraftcontroller.yaml
│   ├── kafka.yaml
│   └── controlcenter.yaml
├── 04-ingress-nginx/
│   ├── README.md
│   ├── values.yaml
│   ├── kafka-bootstrap-service.yaml
│   └── controlcenter-ingress.yaml
├── 05-validation/
│   ├── topic.yaml
│   ├── requirements.txt
│   ├── smoke_test.py
│   └── producer_app.py
└── 06-teardown/
    └── teardown.sh
```

The numeric prefixes are the deployment order. KRaft must be ready before
Kafka; Kafka's broker Services must exist before ingress-nginx is asked to use
them; the topic and clients come last.

## Prerequisites

The commands below assume:

- Docker Desktop Kubernetes is running and the intended context is
  `docker-desktop`;
- `kubectl`, Helm 3 or 4, `jq`, Python 3, `curl`, `lsof`, and `nc` are installed;
- the shared CFK release is named `confluent-operator`, is installed in
  `cfk-system`, and is chart version `0.1718.10`;
- Docker Desktop has the `standard` StorageClass and supports a
  `LoadBalancer` Service;
- host ports `80` and `9092–9095` are free;
- the host can download the pinned ingress-nginx chart and container images;
- Docker Desktop has enough CPU, memory, and disk for three controllers, three
  brokers, ingress-nginx, CFK, and—if selected—legacy Control Center.

Control Center is comparatively heavy and can start slowly. Leave it out if
Docker Desktop is memory-constrained. The Kafka routing lab and all Python
validation work without it.

### Run from the lab directory

Change to the directory containing this README before running any command:

```bash
cd cfk-learning-journey/external-access-nginx
```

If the repository itself is already the current directory, use:

```bash
cd external-access-nginx
```

The workspace path contains a comma in
`OneDrive-PsyncopateTechnologies,Inc`. `kubectl -f` interprets commas as
separators between files even when the shell argument is quoted. Therefore,
an absolute `-f` path can be split into two nonexistent paths. Every command
in this guide deliberately uses a path relative to `external-access-nginx/`.

Do not replace commands such as this:

```bash
kubectl apply -f 03-platform/kafka.yaml
```

with `kubectl apply -f "$PWD/03-platform/kafka.yaml"` in this workspace.

## Deploy the lab

Do not continue past a failed validation or wait command.

### 0. Select the cluster and run preflight

```bash
kubectl config use-context docker-desktop
./00-preflight/preflight.sh
```

Preflight checks the intended context, API server, required commands, CFK
installation and CRDs, StorageClass, namespace and IngressClass availability,
host ports, capacity, and whether the archived chart remains downloadable. It
also calls out the unsupported ingress-nginx and Kubernetes `1.36.1`
combination. Read every warning before continuing.

If this is a deliberate resume of a partially deployed lab, inspect the two
namespaces and existing Helm releases manually rather than bypassing a failed
fresh-install check:

```bash
kubectl get namespace kafka-nginx-lab ingress-nginx
helm list --all-namespaces
```

### 1. Create the application and controller namespaces

```bash
kubectl apply -f 01-namespaces/namespaces.yaml
kubectl get namespace kafka-nginx-lab ingress-nginx
```

`kafka-nginx-lab` owns Confluent resources. `ingress-nginx` owns the dedicated
controller release. Keeping them separate makes ownership and teardown clear.

### 2. Add the lab to the existing CFK watch scope

The existing CFK operator is namespace-scoped. Applying Confluent custom
resources in an unwatched namespace would create API objects but no Pods.

Inspect and then add only this lab namespace:

```bash
./02-operator/manage-watch-scope.sh show
./02-operator/manage-watch-scope.sh add
```

The script reads the live Helm values, preserves every existing
`namespaceList` entry, uses `--reuse-values`, requests rollback on failure, and
verifies the operator rollout. It never installs a second CFK operator or
changes the CFK version.

Verify the final list:

```bash
helm get values confluent-operator -n cfk-system -o json |
  jq '{namespaced, namespaceList}'

kubectl -n cfk-system rollout status deployment/confluent-operator \
  --timeout=10m
```

The list must contain `kafka-nginx-lab` without losing any pre-existing
namespace.

### 3. Deploy the three-node KRaft quorum

```bash
kubectl apply -f 03-platform/kraftcontroller.yaml

kubectl wait -n kafka-nginx-lab \
  --for=jsonpath='{.status.phase}'=RUNNING \
  kraftcontroller/kraftcontroller \
  --timeout=10m

kubectl get -n kafka-nginx-lab kraftcontroller,pod,pvc -o wide
```

There are three controllers so the metadata quorum is two of three. Because
Docker Desktop provides one Kubernetes node, this is an educational quorum,
not node-level fault tolerance.

### 4. Deploy the three Kafka brokers

```bash
kubectl apply -f 03-platform/kafka.yaml

kubectl wait -n kafka-nginx-lab \
  --for=jsonpath='{.status.phase}'=RUNNING \
  kafka/kafka \
  --timeout=15m

kubectl get -n kafka-nginx-lab kafka,pod,pvc,service -o wide
```

The significant listener configuration is:

```yaml
listeners:
  external:
    tls:
      enabled: false
    externalAccess:
      type: staticForPortBasedRouting
      staticForPortBasedRouting:
        host: 127.0.0.1
        portOffset: 9093
```

CFK uses `portOffset + broker ID`, producing ports `9093`, `9094`, and `9095`.
Static routing configures broker metadata; it does not create the external
controller or its TCP routing. Those are installed next.

Confirm that CFK created one internal Service for each broker:

```bash
kubectl get service -n kafka-nginx-lab \
  kafka-0-internal kafka-1-internal kafka-2-internal
```

Each service must have an endpoint before continuing:

```bash
for broker in 0 1 2; do
  kubectl get endpointslice -n kafka-nginx-lab \
    -l "kubernetes.io/service-name=kafka-${broker}-internal"
done
```

### 5. Create the bootstrap Service

The broker-specific Services are CFK-managed. This lab adds one Service that
selects all Kafka brokers so any of them can answer the first metadata request.
Its metadata and selector are adapted from Confluent's official example; the
namespace-specific differences are documented in
`04-ingress-nginx/README.md`:

```bash
kubectl apply --server-side --dry-run=server \
  -f 04-ingress-nginx/kafka-bootstrap-service.yaml

kubectl apply -f 04-ingress-nginx/kafka-bootstrap-service.yaml

kubectl get service -n kafka-nginx-lab kafka-bootstrap -o wide
kubectl get endpointslice -n kafka-nginx-lab \
  -l kubernetes.io/service-name=kafka-bootstrap \
  -o jsonpath='{range .items[*].endpoints[*]}{.targetRef.name}{" ready="}{.conditions.ready}{"\n"}{end}'
```

The EndpointSlice must list ready targets `kafka-0`, `kafka-1`, and `kafka-2`.
The bootstrap Service is for discovery only. It is not a substitute for the
three deterministic broker routes.

### 6. Install the final ingress-nginx chart

Install directly from the archived upstream repository and pin the exact final
version:

```bash
helm upgrade --install ingress-nginx ingress-nginx \
  --repo https://kubernetes.github.io/ingress-nginx \
  --namespace ingress-nginx \
  --version 4.15.1 \
  -f 04-ingress-nginx/values.yaml \
  --wait \
  --timeout 10m
```

The values file configures one controller LoadBalancer and the following raw
TCP map:

```yaml
tcp:
  "9092": "kafka-nginx-lab/kafka-bootstrap:9092"
  "9093": "kafka-nginx-lab/kafka-0-internal:9092"
  "9094": "kafka-nginx-lab/kafka-1-internal:9092"
  "9095": "kafka-nginx-lab/kafka-2-internal:9092"
```

The chart exposes those keys as ports on the controller Service and points the
controller at its generated TCP-services ConfigMap. This is the functional
equivalent of the official example's Helm `tcp.*` settings. Do not apply the
official `ingress-service-portbased.yaml`: it is an HTTP object and is not in
Kafka's TCP data path. See `04-ingress-nginx/README.md` for the source-by-source
comparison.

Verify all three pieces:

```bash
helm list -n ingress-nginx

kubectl -n ingress-nginx rollout status \
  deployment/ingress-nginx-controller \
  --timeout=10m

kubectl get deployment,pod,service,configmap -n ingress-nginx -o wide
kubectl describe configmap ingress-nginx-tcp -n ingress-nginx
```

The ConfigMap must show all four mappings exactly. Inspect the controller
arguments if it does not:

```bash
kubectl get deployment ingress-nginx-controller -n ingress-nginx \
  -o jsonpath='{.spec.template.spec.containers[0].args}'
echo
```

The arguments must reference `ingress-nginx/ingress-nginx-tcp`.

### 7. Verify the external TCP path

Docker Desktop may display an `EXTERNAL-IP` from its internal VM network even
though it publishes the LoadBalancer ports on the Mac loopback interface. The
Kafka clients in this lab always use `127.0.0.1`:

```bash
kubectl get service ingress-nginx-controller -n ingress-nginx -o wide

for port in 9092 9093 9094 9095; do
  nc -vz 127.0.0.1 "$port"
done
```

A successful TCP connection only proves that a listener exists. The metadata,
produce, and consume test in step 9 is the real end-to-end proof.

Inspect what each broker advertises:

```bash
for broker in 0 1 2; do
  kubectl exec -n kafka-nginx-lab "kafka-${broker}" -c kafka -- \
    grep '^advertised.listeners' \
    /opt/confluentinc/etc/kafka/kafka.properties
done
```

The external entries must be exactly:

```text
kafka-0 -> EXTERNAL://127.0.0.1:9093
kafka-1 -> EXTERNAL://127.0.0.1:9094
kafka-2 -> EXTERNAL://127.0.0.1:9095
```

Other internal, replication, and controller listener entries on the same lines
are expected.

### 8. Create the validation topic

```bash
kubectl apply -f 05-validation/topic.yaml

kubectl wait -n kafka-nginx-lab \
  --for=jsonpath='{.status.appState}'=Created \
  kafkatopic/orders \
  --timeout=5m

kubectl get kafkatopic orders -n kafka-nginx-lab -o wide
```

The topic has six partitions and three replicas. Six partitions make it
possible to place leaders on every broker and exercise every broker-specific
NGINX route.

### 9. Run the host-side smoke test

Run this on the Mac, not inside Kubernetes. Its purpose is to prove the same
network path an actual external client uses:

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r 05-validation/requirements.txt
python 05-validation/smoke_test.py
```

The test performs stronger checks than a port probe:

1. bootstrap through `127.0.0.1:9092`;
2. assert broker metadata advertises exactly `127.0.0.1:9093–9095`;
3. verify all three broker IDs lead at least one `orders` partition;
4. produce directly to every partition with `acks=all`;
5. consume only the records created by this test run;
6. fail nonzero on a missing broker, incorrect address, delivery error, or
   missing record.

The successful traffic stages include:

```text
delivered 30/30 records to partitions [0, 1, 2, 3, 4, 5]
consumed 30/30 records from this run
ALL CHECKS PASSED
```

Do not treat a successful `nc` or bootstrap-only connection as equivalent.

Run the longer-lived sample producer after the smoke test:

```bash
python 05-validation/producer_app.py 25 30
```

This sends approximately 25 records per second for 30 seconds to `orders` and
exits nonzero if any delivery fails. A complete run ends with
`delivered=750 failed=0 attempted=750`. Keep it running longer while viewing
the topic in Control Center by increasing the second argument.

### 10. Optionally deploy Control Center (Legacy)

Control Center is not required to validate Kafka routing. It connects to
Kafka's cluster-internal listener at
`kafka.kafka-nginx-lab.svc.cluster.local:9071`, so its success does **not**
prove the external NGINX ports work. Use the smoke test for that proof.

The Kafka CR enables its Confluent metrics reporter and the Control Center CR
enables topic inspection. Together these settings support cluster metrics and
viewing records in this small lab; they add resource overhead to every broker.

Deploy the CR only if Docker Desktop has enough free capacity:

```bash
kubectl apply -f 03-platform/controlcenter.yaml

kubectl wait -n kafka-nginx-lab \
  --for=jsonpath='{.status.phase}'=RUNNING \
  controlcenter/controlcenter \
  --timeout=15m

kubectl get controlcenter,pod,service,pvc -n kafka-nginx-lab -o wide
```

Create the ordinary HTTP route:

```bash
kubectl apply -f 04-ingress-nginx/controlcenter-ingress.yaml
kubectl get ingress -n kafka-nginx-lab -o wide
```

Verify host-based routing without relying on browser DNS behavior:

```bash
curl -fsS \
  -H 'Host: controlcenter.localhost' \
  http://127.0.0.1/2.0/status/app_info
```

Then open <http://controlcenter.localhost>.

To inspect records:

1. select the Kafka cluster;
2. open **Topics**;
3. choose **orders**;
4. open the messages view;
5. select all partitions and an offset range that includes the latest records;
6. run `python 05-validation/producer_app.py 25 120` in another terminal to
   watch new records arrive.

Control Center may take several minutes to initialize its internal topics. If
the Ingress is unavailable but the Pod is ready, use a port-forward fallback:

```bash
kubectl port-forward -n kafka-nginx-lab \
  service/controlcenter 9021:9021
```

Keep that command running and open <http://127.0.0.1:9021> in another window.
The fallback bypasses ingress-nginx and is useful for separating a Control
Center problem from an HTTP Ingress problem.

## Inspect the complete running state

```bash
kubectl get \
  kraftcontroller,kafka,controlcenter,kafkatopic,pod,pvc,service,ingress \
  -n kafka-nginx-lab \
  -o wide

kubectl get deployment,pod,service,configmap -n ingress-nginx -o wide
helm list -n ingress-nginx
```

If Control Center was not installed, the first command may print that no
Control Center resource exists; the Kafka lab can still be healthy.

## Configuration invariants

The following values form one contract and must change together:

| Contract item | Source | Required value |
|---|---|---|
| Advertised host | `03-platform/kafka.yaml` | `127.0.0.1` |
| First advertised broker port | `03-platform/kafka.yaml` | `9093` |
| NGINX broker ports | `04-ingress-nginx/values.yaml` | `9093`, `9094`, `9095` |
| NGINX upstreams | `04-ingress-nginx/values.yaml` | matching `kafka-N-internal:9092` |
| Client bootstrap | validation scripts | `127.0.0.1:9092` |
| NGINX bootstrap upstream | values and Service manifest | `kafka-bootstrap:9092` |

Changing only one side typically produces the classic Kafka symptom:
bootstrap succeeds, metadata is returned, then produce and consume time out.

Changing `host` or `portOffset` on an existing Kafka cluster requires a broker
roll so each Pod regenerates `kafka.properties`. After updating both manifests:

```bash
kubectl rollout restart statefulset/kafka -n kafka-nginx-lab
kubectl rollout status statefulset/kafka -n kafka-nginx-lab --timeout=15m
```

Scaling from three brokers also requires another externally exposed port and
another correct NGINX TCP mapping. A replica-count edit alone is incomplete.

### Using a client on another machine

`127.0.0.1` works only for a client running on this Docker Desktop host. For a
remote client, use a DNS name that resolves to the controller LoadBalancer's
routable address, place that name in `staticForPortBasedRouting.host`, and open
the bootstrap plus every broker port through intervening firewalls. Update the
client bootstrap address and smoke-test expectations at the same time, then
roll Kafka so its generated `advertised.listeners` changes.

If TLS is added, the advertised DNS name must also be covered by the broker
certificate SANs. Keep Kafka as end-to-end TCP through NGINX; do not turn the
broker routes into HTTP rules or enable PROXY-protocol bytes unless Kafka is
explicitly configured to understand them.

## Troubleshooting

### Fast diagnostic sequence

```bash
# CFK operator and watch scope
./02-operator/manage-watch-scope.sh show
kubectl get pod -n cfk-system -l app=confluent-operator

# Confluent resource phases and events
kubectl get kraftcontroller,kafka,controlcenter,kafkatopic -n kafka-nginx-lab
kubectl get events -n kafka-nginx-lab \
  --sort-by=.metadata.creationTimestamp | tail -50

# Broker Services and endpoints
kubectl get service,endpoints,endpointslice -n kafka-nginx-lab

# Controller release, TCP map, Service, and recent logs
helm status ingress-nginx -n ingress-nginx
kubectl describe configmap ingress-nginx-tcp -n ingress-nginx
kubectl get service ingress-nginx-controller -n ingress-nginx -o wide
kubectl logs -n ingress-nginx \
  deployment/ingress-nginx-controller \
  --tail=200

# External metadata and data-path test
python 05-validation/smoke_test.py
```

### Symptom table

| Symptom | Likely cause | Action |
|---|---|---|
| Preflight warns about Kubernetes `1.36.1` | Final ingress-nginx matrix ends at `1.35` | Treat it as an unsupported lab; use Kubernetes `1.35` or a maintained controller |
| CRs exist but no component Pods appear | `kafka-nginx-lab` is not in CFK's watch list | Run `manage-watch-scope.sh show`, then `add` |
| KRaft or Kafka Pods remain `Pending` | Insufficient CPU/memory, storage, or single-node scheduling constraint | Describe the Pod and check node allocation and StorageClass |
| ingress-nginx Helm install fails validation | Retired chart is incompatible with Kubernetes `1.36.1` | Stop; do not bypass API validation |
| Controller Service stays `<pending>` | Docker Desktop LoadBalancer support is unavailable or a host port is occupied | Check `lsof` for `80` and `9092–9095`; rerun preflight |
| NGINX logs `service not found` | Kafka or the bootstrap Service was not created before the chart | Finish steps 4 and 5, verify service names, then run `helm upgrade` again |
| `9092` connects but produce times out | Advertised broker routes do not match the TCP map | Compare broker properties, ConfigMap values, and the contract table |
| Some partitions fail while others work | A broker port points to the wrong `kafka-N-internal` Service | Correct the exact port-to-broker mapping; never round-robin a broker route |
| Client attempts IPv6 `::1` and reports refusal | Kafka was configured with `localhost` rather than `127.0.0.1` | Restore the numeric IPv4 advertised host and roll Kafka |
| Smoke test says a broker leads no partition | Leadership is skewed after a roll | Inspect `orders` partition leaders and run a preferred leader election before retesting |
| `controlcenter.localhost` returns NGINX `404` | Host rule did not match or the HTTP Ingress is absent | Apply the C3 Ingress and test with an explicit `Host` header |
| Control Center returns `502` | Its Pod is not ready or Service has no endpoint | Inspect Control Center phase, logs, probes, and endpoints |
| UI opens but expected records are not visible | Wrong topic/partition/offset window, or the producer has stopped | Select `orders`, all partitions, a suitable offset, and rerun the producer |
| `kubectl -f` says half an absolute path does not exist | The workspace comma was parsed as a file-list separator | Run from this directory and use relative `-f` paths |
| Namespace deletion hangs | CFK or Service finalizers were orphaned by deleting in the wrong order | Keep CFK watching the namespace and use the ordered teardown script; do not immediately force-remove finalizers |

If Helm has already requested deletion of the dedicated controller Service but
Docker Desktop leaves only its LoadBalancer cleanup finalizer, verify both the
deletion timestamp and finalizer before changing anything:

```bash
kubectl get service ingress-nginx-controller -n ingress-nginx \
  -o custom-columns='NAME:.metadata.name,DELETING:.metadata.deletionTimestamp,FINALIZERS:.metadata.finalizers'
```

Only when `DELETING` is nonempty and the lab-owned Service is blocked solely by
`service.kubernetes.io/load-balancer-cleanup`, clear that orphaned local
finalizer and rerun teardown:

```bash
kubectl patch service ingress-nginx-controller -n ingress-nginx \
  --type=json \
  -p='[{"op":"remove","path":"/metadata/finalizers"}]'
```

Do not use this shortcut for a live cloud LoadBalancer; it can orphan provider
infrastructure.

### Control Center-specific checks

```bash
kubectl get controlcenter controlcenter -n kafka-nginx-lab -o yaml
kubectl get pod controlcenter-0 -n kafka-nginx-lab -o wide
kubectl logs controlcenter-0 -n kafka-nginx-lab \
  -c controlcenter \
  --tail=300
kubectl get endpoints controlcenter -n kafka-nginx-lab
```

If the Pod is healthy through port-forward but not through
`controlcenter.localhost`, troubleshoot the Ingress. If both paths fail,
troubleshoot Control Center or its Kafka dependency first.

## Teardown

Teardown permanently deletes the `orders` topic, Kafka data, KRaft metadata,
Control Center state, PVCs, the controller release, and both lab namespaces.
Do not run it against data you need to retain.

From this directory, run:

```bash
./06-teardown/teardown.sh
```

The script removes resources in dependency order:

1. validation topic;
2. optional Control Center Ingress and Control Center CR;
3. ingress-nginx Helm release;
4. bootstrap Service;
5. Kafka CR and then the KRaftController CR;
6. remaining PVCs and both lab namespaces;
7. only `kafka-nginx-lab` from the existing CFK watch list;
8. final absence checks.

CFK must continue watching `kafka-nginx-lab` until its custom resources have
finished finalizing. Removing the watch entry or namespace first can strand
resources in `Terminating`.

Verify the result:

```bash
kubectl get namespace kafka-nginx-lab ingress-nginx
helm list --all-namespaces
./02-operator/manage-watch-scope.sh show
```

Both namespaces and the `ingress-nginx` release should be absent, and the
watch-scope command should say `kafka-nginx-lab` is not watched. Other CFK
namespaces and the shared `confluent-operator` release must remain unchanged.

## Production gaps and migration direction

This lab deliberately leaves all of the following unresolved:

- ingress-nginx is retired and receives no security fixes;
- Kubernetes `1.36.1` is outside its last test matrix;
- Kafka and Control Center have no TLS, credentials, or authorization;
- the advertised address is loopback-only;
- three replicas on one Docker Desktop node do not provide node availability;
- one ingress controller and one LoadBalancer are a shared failure domain;
- static port routing requires one stable port per broker and manual changes
  when scaling;
- Control Center (Legacy) is deprecated and is not available in Confluent
  Platform 8.0 or later;
- local dynamic storage, capacity, backups, monitoring, upgrades, and disaster
  recovery are not designed for production.

For a maintained implementation, evaluate Gateway API with an implementation
that supports `TCPRoute`, or a supported L4 ingress/gateway product. Preserve
the Kafka-specific invariant: bootstrap may reach any broker, but every
advertised broker endpoint must route deterministically to that exact broker.

## Authoritative references

- [Kubernetes Steering and Security Response Committees: ingress-nginx statement](https://kubernetes.io/blog/2026/01/29/ingress-nginx-statement/)
- [Archived community ingress-nginx repository and retirement notice](https://github.com/kubernetes/ingress-nginx)
- [Final ingress-nginx support matrix](https://github.com/kubernetes/ingress-nginx/blob/main/README.md)
- [Final ingress-nginx chart `4.15.1` release](https://github.com/kubernetes/ingress-nginx/releases/tag/helm-chart-4.15.1)
- [ingress-nginx TCP and UDP services configuration](https://kubernetes.github.io/ingress-nginx/user-guide/exposing-tcp-udp-services/)
- [Confluent examples: external access with static port-based routing](https://github.com/confluentinc/confluent-kubernetes-examples/tree/master/networking/external-access-static-port-based)
- [Confluent example: Kafka bootstrap Service](https://github.com/confluentinc/confluent-kubernetes-examples/blob/master/networking/external-access-static-port-based/kafka-bootstrap-service.yaml)
- [Confluent example: port-based HTTP Ingress analyzed by this lab](https://github.com/confluentinc/confluent-kubernetes-examples/blob/master/networking/external-access-static-port-based/ingress-service-portbased.yaml)
- [Confluent: port-based static access with CFK](https://docs.confluent.io/operator/current/co-staticportbased.html)
- [Confluent for Kubernetes planning and compatibility matrix](https://docs.confluent.io/operator/current/co-plan.html)
- [Confluent for Kubernetes KRaft quick start and Control Center access](https://docs.confluent.io/operator/current/co-quickstart.html)
- [CFK custom resource API reference](https://docs.confluent.io/operator/current/co-api.html)
- [Confluent Platform license management with CFK](https://docs.confluent.io/operator/current/co-license.html)
