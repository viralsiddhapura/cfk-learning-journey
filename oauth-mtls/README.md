# CFK OAuth with custom TLS

This directory turns the OAuth design in `doc/oauth-mtls/README.md` into
version-controlled manifests and scripts. It intentionally separates the two
deployment choices so that a learner can see exactly which resources belong to
each one.

The alternatives are mutually exclusive for a given Kafka cluster:

- **Approach A — greenfield:** Keycloak, one KRaft controller, one Kafka broker,
  and one OAuth test client in `oauth-mtls-lab`.
- **Approach B — overlay:** Keycloak and the OAuth test client in
  `oauth-mtls-lab`, with a new `oauth:9094` listener added to the existing
  `production-mtls` Kafka cluster. Existing mTLS listeners remain unchanged.

Both approaches use OAuth `client_credentials` with a client ID and client
secret. This is non-interactive machine authentication, but it is not
Confluent's client-assertion/passwordless OAuth feature, which requires a newer
Confluent Platform release than the pinned `7.9.8` lab.

## Directory layout

```text
oauth-mtls/
├── README.md
├── shared/
│   ├── 00-platform/
│   ├── 02-security/
│   ├── 03-components/
│   ├── 05-workloads/
│   └── 06-runbooks/
├── approach-a/
│   ├── 00-platform/
│   ├── 01-operator/
│   ├── 02-security/
│   ├── 03-components/
│   ├── 04-policies/
│   ├── 05-workloads/
│   └── 06-runbooks/
└── approach-b/
    ├── 00-platform/
    ├── 01-operator/
    ├── 02-security/
    ├── 03-components/
    ├── 04-policies/
    ├── 05-workloads/
    └── 06-runbooks/
```

`shared/` contains the native Kubernetes resources common to both branches:
the namespace, Keycloak, its realm import, and the trust-only OAuth client.
Each approach contains only its branch-specific CFK resources and operational
steps.

## Choose one branch

Use [Approach A](approach-a/README.md) when isolation and clarity matter more
than resource consumption. It requires the existing CFK operator to watch the
new namespace.

Use [Approach B](approach-b/README.md) when the existing `production-mtls`
cluster is healthy and avoiding another Kafka/KRaft pair matters more. It
requires a reviewed, sequential Kafka roll. The operator does not need to watch
the Keycloak namespace because Keycloak and the client are native Kubernetes
objects.

## Security boundaries

- Generated CA keys, leaf private keys, truststores, and OAuth client secrets
  stay under `~/.cfk-pki/oauth-mtls-lab`, outside Git.
- Committed YAML contains only Secret names and non-secret placeholders.
- TLS encrypts traffic and authenticates servers. OAuth authenticates the Kafka
  client by JWT. The OAuth listener does not request a TLS client certificate.
- Kafka ACLs and Confluent RBAC are intentionally absent. Authentication alone
  does not limit what an accepted principal may do.
- Keycloak's single replica and `dev-file` database are learning-only.

Start with [Shared security and Keycloak](shared/02-security/README.md), then
follow exactly one approach's deployment runbook.

