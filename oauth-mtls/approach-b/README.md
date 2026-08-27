# Approach B: add OAuth to the existing mTLS Kafka cluster

Approach B keeps the healthy `production-mtls` KRaft and Kafka deployment and
adds one internal Kafka listener:

- endpoint: `kafka.production-mtls.svc.cluster.local:9094`;
- transport: server-authenticated TLS with a user-provided listener
  certificate;
- Kafka authentication: `SASL/OAUTHBEARER`;
- identity provider: the Keycloak deployment in `oauth-mtls-lab`;
- existing Kafka internal, replication, and controller communication:
  unchanged mandatory mTLS.

This is the lower-resource branch. Do not deploy Approach A at the same time.
The common namespace, Keycloak, realm, PKI, client credentials, and OAuth test
Pod are defined under `../shared`. Start with
[`../shared/02-security/README.md`](../shared/02-security/README.md) and
[`../shared/06-runbooks/DEPLOY-KEYCLOAK.md`](../shared/06-runbooks/DEPLOY-KEYCLOAK.md).

## Directory layout

```text
approach-b/
├── 00-platform/
│   └── README.md
├── 01-operator/
│   └── README.md
├── 02-security/
│   ├── README.md
│   └── scripts/
│       ├── generate-listener-certificate.sh
│       ├── preflight.sh
│       ├── publish-secrets.sh
│       └── wait-kafka-roll.sh
├── 03-components/
│   └── kafka.yaml
├── 04-policies/
│   └── allow-oauth-lab-to-kafka.yaml
├── 05-workloads/
│   ├── README.md
│   └── oauth-test-settings.yaml
└── 06-runbooks/
    ├── DEPLOY.md
    └── ROLLBACK.md
```

## Source-of-truth rule

[`03-components/kafka.yaml`](03-components/kafka.yaml) is a complete variant
of `production-mtls/03-components/kafka.yaml`, not a partial Kafka CR. While
Approach B is selected, it is the **only** Kafka manifest that may be applied
to `production-mtls/Kafka/kafka`.

Do not apply the original `production-mtls/03-components/kafka.yaml` during
the experiment. Doing so removes the OAuth fields and starts an unplanned
Kafka rollback roll. Do not apply a partial Kafka object with another
server-side-apply field manager either. In this CFK CRD, custom listeners,
JVM options, volumes, and mounts are atomic arrays; a second manager can
replace or conflict with an entire array.

The full variant intentionally duplicates the current base. Before the first
enablement, `preflight.sh` proves that:

1. the live Kafka CR still matches the original base manifest;
2. the full variant still differs only by the reviewed OAuth additions;
3. Kafka, KRaft, the existing mTLS client, and the CFK operator are healthy;
4. port `9094`, listener name `oauth`, Secret names, and mount paths are free;
5. the Kubernetes context and exact Kafka object are pinned in an off-repo
   preflight record.

If the production base changes later, manually rebase this complete variant,
review the entire diff, and rerun the preflight. Never resolve drift by blindly
copying a live object back into Git.

## What is intentionally unchanged

- three Kafka brokers and three KRaft controllers;
- Kafka and KRaft PVCs, storage class, replicas, PDB, and broker IDs;
- mandatory mTLS on Kafka internal and replication listeners;
- mandatory mTLS from Kafka to KRaft;
- metric reporter and Kafka REST TLS;
- absence of Kafka ACLs and Confluent RBAC.

OAuth authenticates a client; it does not authorize an operation. In this
learning environment, a token that passes issuer, signature, audience, and
principal-claim validation is not restricted by Kafka ACLs or Confluent RBAC.

## Execution

Follow [DEPLOY.md](06-runbooks/DEPLOY.md). Use
[ROLLBACK.md](06-runbooks/ROLLBACK.md) to remove the listener safely.

All generated keys, certificates, truststores, snapshots, and preflight files
remain below `$HOME/.cfk-pki/oauth-mtls-lab`, outside Git. No CA private key or
OAuth client secret belongs in this directory.
