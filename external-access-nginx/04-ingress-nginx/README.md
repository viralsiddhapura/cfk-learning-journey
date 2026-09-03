# NGINX service layer and Confluent example alignment

This directory adapts Confluent's official
`networking/external-access-static-port-based` example for the local
`kafka-nginx-lab` namespace. It preserves the example's functional design:
one bootstrap Service may reach every broker, while a separate external TCP
port routes deterministically to each CFK-created broker Service.

The comparison was made against repository snapshot
`887857b7943b9cf76790db2c29abe5851e8babb3`:

- [upstream Kafka bootstrap Service](https://github.com/confluentinc/confluent-kubernetes-examples/blob/887857b7943b9cf76790db2c29abe5851e8babb3/networking/external-access-static-port-based/kafka-bootstrap-service.yaml)
- [upstream port-based Ingress](https://github.com/confluentinc/confluent-kubernetes-examples/blob/887857b7943b9cf76790db2c29abe5851e8babb3/networking/external-access-static-port-based/ingress-service-portbased.yaml)
- [upstream scenario README](https://github.com/confluentinc/confluent-kubernetes-examples/blob/887857b7943b9cf76790db2c29abe5851e8babb3/networking/external-access-static-port-based/README.rst)

Pinning the reviewed snapshot makes the local differences auditable even if
the upstream `master` branch changes later.

## File ownership

| Local file or resource | Owner | Purpose |
|---|---|---|
| `kafka-bootstrap-service.yaml` | This repository / `kubectl` | Select all Kafka brokers for initial metadata discovery |
| `values.yaml` | This repository; rendered by Helm | Configure the NGINX LoadBalancer and four raw TCP routes |
| `controlcenter-ingress.yaml` | This repository / `kubectl` | Route browser HTTP traffic to Control Center |
| `kafka-N-internal` Services | CFK | Select exactly broker `N`; never copy or take ownership of them |
| `ingress-nginx-tcp` ConfigMap | ingress-nginx Helm release | Hold the rendered TCP upstream map |
| `ingress-nginx-controller` Service | ingress-nginx Helm release | Expose ports `80` and `9092-9095` |

Keep a single manager for every object. In particular, do not hand-create the
Helm-owned TCP ConfigMap or controller Service, and do not replace CFK's
broker-specific Services.

## What was adopted from Confluent

The local `kafka-bootstrap-service.yaml` carries the upstream Confluent
association labels and annotations, Prometheus discovery annotations,
four-label broker selector, TCP `9092` port, explicit `ClusterIP` type, and
explicit `sessionAffinity: None`. The namespace and `clusterId` are changed
from the example value to `kafka-nginx-lab`. Standard Kubernetes application
labels are retained as additional metadata.

The `platform.confluent.io/*` annotations identify the associated Kafka custom
resource. They do not transfer ownership to CFK: this Service has no CFK
`ownerReferences` and remains a repository-managed object. The
`prometheus.io/*` annotations are discovery hints; they do not install or
configure Prometheus.

The selector intentionally resolves all three Kafka Pods:

```text
app=kafka
clusterId=kafka-nginx-lab
confluent-platform=true
type=kafka
```

That fan-out is correct only for the bootstrap endpoint. The CFK-managed
`kafka-0-internal`, `kafka-1-internal`, and `kafka-2-internal` Services each
select one broker and are used for all advertised broker routes.

### Reviewed differences

| Concern | Upstream example | Local implementation |
|---|---|---|
| Namespace | Manifests use `confluent`, while README TCP routes use `operator` | Every reference consistently uses `kafka-nginx-lab` |
| External bootstrap | Port `9093` | Port `9092` |
| Advertised broker ports | `9094-9096` | `9093-9095`, matching the unchanged Kafka CR's `portOffset` |
| Ingress installation | Obsolete `stable/nginx-ingress` chart | Pinned community ingress-nginx chart `4.15.1`, for this lab only |
| Kafka HTTP Ingress | Four duplicate `/` paths | Omitted; Kafka uses only raw TCP mappings |
| Web UI | Not part of these two files | Separate HTTP Ingress for optional Control Center |

The port-number difference is intentional and internally consistent. Kafka
advertises only the three broker ports; clients receive them after connecting
to the independent bootstrap port.

## Why the upstream HTTP Ingress is not copied

The upstream file is named `ingress-service-portbased.yaml`, but its object is
a normal Kubernetes HTTP `Ingress`. It declares the same host and `/` path four
times, once for each broker and once for bootstrap. Kafka is a binary TCP
protocol, so HTTP host/path rules cannot select a broker by destination port.
Only one of those duplicate HTTP paths can serve a request; the object is not
the mechanism that implements Kafka static port routing.

The operative part of the upstream scenario is instead the ingress controller
installation in its README, where `tcp.<port>=<namespace>/<service>:9092`
values are supplied to Helm. Local `values.yaml` is the current chart form of
that same mechanism:

| External port | Local upstream | Kafka role |
|---:|---|---|
| `9092` | `kafka-nginx-lab/kafka-bootstrap:9092` | Bootstrap metadata |
| `9093` | `kafka-nginx-lab/kafka-0-internal:9092` | Broker 0 |
| `9094` | `kafka-nginx-lab/kafka-1-internal:9092` | Broker 1 |
| `9095` | `kafka-nginx-lab/kafka-2-internal:9092` | Broker 2 |

For that reason there is deliberately no local Kafka HTTP Ingress manifest.
Adding one for filename parity would create an unused, ambiguous route and
would make the deployment less reliable. `controlcenter-ingress.yaml` is
valid because Control Center really is an HTTP application.

## Deploy and verify

Run these commands from the parent `external-access-nginx` directory after
Kafka is ready and CFK has created all three broker Services:

```bash
kubectl apply --server-side --dry-run=server \
  -f 04-ingress-nginx/kafka-bootstrap-service.yaml
kubectl apply -f 04-ingress-nginx/kafka-bootstrap-service.yaml

helm upgrade --install ingress-nginx ingress-nginx \
  --repo https://kubernetes.github.io/ingress-nginx \
  --namespace ingress-nginx \
  --version 4.15.1 \
  -f 04-ingress-nginx/values.yaml \
  --wait \
  --timeout 10m
```

Confirm that bootstrap has exactly three ready targets:

```bash
kubectl get endpointslice -n kafka-nginx-lab \
  -l kubernetes.io/service-name=kafka-bootstrap \
  -o jsonpath='{range .items[*].endpoints[*]}{.targetRef.name}{" ready="}{.conditions.ready}{"\n"}{end}'
```

Expected target names are `kafka-0`, `kafka-1`, and `kafka-2`. Endpoint order
is not significant.

Confirm that Helm rendered the four TCP routes and exposed their ports:

```bash
kubectl get configmap ingress-nginx-tcp -n ingress-nginx -o yaml
kubectl get service ingress-nginx-controller -n ingress-nginx -o yaml
kubectl get deployment ingress-nginx-controller -n ingress-nginx \
  -o jsonpath='{.spec.template.spec.containers[0].args}'
echo
```

Finally, use the repository smoke test. It verifies metadata, all three
broker identities, and end-to-end produce/consume behavior; a successful TCP
socket probe alone is insufficient:

```bash
python 05-validation/smoke_test.py
```

## Production boundary

This is a provenance-aligned learning implementation, not a claim that the
upstream example or this local cluster is production-ready. The upstream
scenario still references the obsolete `stable/nginx-ingress` chart, while
this lab uses the final community ingress-nginx chart. Community ingress-nginx
is now retired and should be replaced by a maintained Layer-4 controller or a
Gateway API implementation with `TCPRoute` before production use. Production
also requires TLS, authentication, authorization, routable DNS, monitoring,
capacity planning, multi-node failure isolation, and an upgrade strategy.
