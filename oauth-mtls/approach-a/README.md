# Approach A: isolated OAuth + mTLS learning cluster

This directory is the version-controlled definition of Approach A from the
OAuth + mTLS runbook. It creates a disposable, isolated Confluent Platform
cluster in `oauth-mtls-lab` while reusing the existing two-replica CFK
operator in `cfk-system`.

The topology is intentionally small:

- one HTTPS Keycloak replica with a persistent development database;
- one KRaft controller;
- one Kafka broker;
- one OAuth test client;
- custom TLS on every exercised network path;
- mandatory mTLS for Kafka-to-KRaft and inter-broker/internal traffic;
- SASL/OAUTHBEARER over TLS on the dedicated Kafka listener at port `9094`;
- no Kafka ACLs and no Confluent RBAC.

This is a learning environment, not a production or high-availability
topology. A production deployment needs at least three brokers and three
controllers, a highly available identity provider backed by an external
database, authorization, monitoring, backups, and managed secrets.

## Repository layout

```text
approach-a/
├── 00-platform/
│   └── README.md
├── 01-operator/
│   ├── README.md
│   └── scripts/
│       └── manage-watch-scope.sh
├── 02-security/
│   ├── README.md
│   └── scripts/
│       └── publish-cfk-tls.sh
├── 03-components/
│   ├── kraftcontroller.yaml
│   └── kafka.yaml
├── 04-policies/
│   ├── README.md
│   └── network-policy.yaml
├── 05-workloads/
│   ├── README.md
│   └── oauth-test-settings.yaml
└── 06-runbooks/
    ├── CLEANUP.md
    └── DEPLOY.md
```

The following resources are shared by both OAuth approaches and are referenced
rather than duplicated here:

- `../shared/00-platform/namespace.yaml`;
- `../shared/02-security/` for Keycloak certificates, JVM trust, and OAuth
  credential initialization;
- `../shared/03-components/keycloak-realm.yaml` and `keycloak.yaml`;
- `../shared/05-workloads/oauth-client.yaml`;
- `../shared/06-runbooks/` for Keycloak and OAuth validation.

## Execution order

1. Follow [`06-runbooks/DEPLOY.md`](06-runbooks/DEPLOY.md).
2. Create the shared namespace.
3. Add `oauth-mtls-lab` to the existing operator's live watch list.
4. Generate and publish the shared Keycloak/TLS/OAuth security material.
5. Deploy and validate Keycloak.
6. Publish the Kafka and KRaft PEM Secrets.
7. Deploy KRaft, then Kafka.
8. Deploy the Approach A settings and shared OAuth client.
9. Run the positive and negative tests from the shared test runbook.

The NetworkPolicy is deliberately optional. Establish a healthy baseline
before applying it, because Kubernetes distributions differ in how probes and
`kubectl port-forward` interact with ingress policy.

## Security boundaries

- No private key, client secret, access token, password, truststore, or
  generated Secret manifest belongs in Git.
- Runtime PKI remains under `~/.cfk-pki/oauth-mtls-lab`.
- Keycloak authenticates the OAuth client; Kafka validates the resulting JWT.
- Kafka does not store the OAuth client's secret.
- The OAuth listener uses server-authenticated TLS, not a TLS client
  certificate. Kafka/KRaft control-plane paths continue to use mTLS.
- Authentication does not grant permissions. Authorization is intentionally
  outside this lab.

For destructive removal, use
[`06-runbooks/CLEANUP.md`](06-runbooks/CLEANUP.md).
