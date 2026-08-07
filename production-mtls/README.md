# CFK user-provided mTLS environment

This directory is the version-controlled definition of a fresh Confluent for
Kubernetes environment in the `production-mtls` namespace. It mirrors the
numbered layout of the existing `production/` environment without modifying
that historical configuration.

The environment uses:

- three Kafka brokers and three KRaft controllers;
- one Connect, one Schema Registry, and one Control Center;
- mandatory mTLS on Kafka internal/replication and KRaft controller listeners;
- distinct certificate identities for Kafka, KRaft, Connect, Schema Registry,
  Control Center, and the validation client;
- user-provided PEM Secrets with two-day leaf certificates;
- the existing cluster-scoped `production-retain` StorageClass.

The 365-day lab CA remains encrypted outside Git and Kubernetes. Only the
two-day leaf certificates are rotated in this exercise. User-provided
certificates are not automatically renewed by CFK.

## Repository layout

```text
production-mtls/
├── 00-platform/
│   └── namespace.yaml
├── 01-operator/
│   └── values.yaml
├── 02-security/
│   ├── README.md
│   └── scripts/
├── 03-components/
│   ├── kraftcontroller.yaml
│   ├── kafka.yaml
│   ├── connect.yaml
│   ├── schemaregistry.yaml
│   └── controlcenter.yaml
├── 04-policies/
│   └── network-policy.yaml
├── 05-workloads/
│   ├── README.md
│   └── mtls-client.yaml
└── 06-runbooks/
    ├── MTLS-TEST-MATRIX.md
    ├── RETIRE-OLD-PRODUCTION-NAMESPACE.md
    └── USER-PROVIDED-MTLS-2-DAY-LAB.md
```

## Execution order

1. Complete Phase A of the
   [mTLS runbook](06-runbooks/USER-PROVIDED-MTLS-2-DAY-LAB.md) to pin the
   Kubernetes context and verify local tools, storage, and capacity.
2. If the old environment is no longer required, follow
   [Retire the old `production` namespace](06-runbooks/RETIRE-OLD-PRODUCTION-NAMESPACE.md).
   This is an explicit destructive operation and is never run automatically.
   It also performs the namespace/operator setup, so continue at Phase C of
   the mTLS runbook.
3. If you keep the old environment, create the namespace from `00-platform`
   and retain both namespaces in the operator watch list. The committed
   `01-operator/values.yaml` represents the post-retirement state and excludes
   `production`; temporarily add `production` to its `namespaceList` before
   the Helm upgrade whenever both environments must coexist.
4. Update the existing CFK operator scope with `01-operator/values.yaml`.
5. Generate, inspect, and publish certificate Secrets using `02-security`.
6. Deploy KRaft first, Kafka second, and the client components from
   `03-components` last.
7. Review the optional NetworkPolicy in `04-policies` for cluster-specific
   probe and ingress requirements before applying it.
8. Deploy the test client from `05-workloads` and run the positive/negative
   mTLS validation.
9. Follow the rotation procedure in `06-runbooks` before the two-day leaf
   certificates expire.

The complete deployment and rotation procedure is in
[User-provided mTLS with two-day rotation](06-runbooks/USER-PROVIDED-MTLS-2-DAY-LAB.md).
Use the separate
[Kafka and KRaft mTLS test matrix](06-runbooks/MTLS-TEST-MATRIX.md) for
`required`/`requested`, principal mapping, and negative certificate tests.

## Important boundaries

- Do not apply these manifests over the existing `production` Kafka/KRaft CRs.
- mTLS authenticates identities but does not grant permissions. Kafka ACLs or
  Confluent RBAC are not enabled yet.
- Connect, Schema Registry, Control Center, and Kafka REST endpoints use TLS,
  but application-level REST authentication is outside this lab.
- `production-retain` is shared and cluster-scoped. Deleting a namespace does
  not delete this StorageClass.
- Generated private keys, passphrases, CSRs, and PKCS#12 files must remain
  outside this repository.
