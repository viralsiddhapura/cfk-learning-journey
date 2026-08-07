# mTLS validation workload

`mtls-client.yaml` creates a non-root, in-cluster test Pod that mounts the
`tls-kafka-admin` Secret read-only. The runbook uses it to prove that:

- a CA-trusted client certificate can connect;
- a client without a certificate is rejected;
- a certificate signed by an untrusted CA is rejected;
- the live server certificate matches the intended generation;
- Kafka and the KRaft quorum remain healthy during rotation.

This Pod is a validation tool, not an application workload and not an external
Kafka access design.
