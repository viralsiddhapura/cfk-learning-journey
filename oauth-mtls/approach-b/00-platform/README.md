# Platform scope

Approach B creates no additional CFK namespace. It uses:

- `oauth-mtls-lab` for the shared Keycloak and OAuth test client;
- `production-mtls` for the existing Kafka and KRaft cluster.

Create `oauth-mtls-lab` from `oauth-mtls/shared/00-platform` before following
the deployment runbook. Do not create another Kafka namespace for this branch.
