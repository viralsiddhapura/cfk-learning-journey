# Approach B workload settings

Apply `oauth-test-settings.yaml`, then deploy the common OAuth client from
`oauth-mtls/shared/05-workloads/oauth-client.yaml`.

The ConfigMap selects the existing Kafka cluster's new listener:

```text
kafka.production-mtls.svc.cluster.local:9094
```

The test Pod remains in `oauth-mtls-lab`. It receives its confidential OAuth
client ID and secret from the shared Kubernetes Secret, requests a JWT from
Keycloak over HTTPS, and then presents that JWT to Kafka over SASL/SSL.

This file contains endpoints only. It contains no password, private key, or
access token.
