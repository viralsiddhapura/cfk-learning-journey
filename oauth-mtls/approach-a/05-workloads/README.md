# Approach A OAuth test workload

The shared OAuth client Pod is configured for this branch by
`oauth-test-settings.yaml`.

Apply the settings first, then the shared Pod:

```bash
kubectl apply \
  -f oauth-mtls/approach-a/05-workloads/oauth-test-settings.yaml

kubectl apply \
  -f oauth-mtls/shared/05-workloads/oauth-client.yaml
```

The Pod expects these resources to exist in `oauth-mtls-lab`:

- `oauth-test-settings` ConfigMap;
- `oauth-kafka-cli` Secret;
- `oauth-wrong-audience` Secret;
- `oauth-client-truststore` Secret.

At startup, it reads the positive OAuth client ID/secret and renders
`/mnt/config/client.properties` into a memory-backed `emptyDir`. Source
Secrets remain mounted read-only. The profile uses `SASL_SSL` and
`OAUTHBEARER`; it has no TLS keystore or client certificate.

Wait for it to become Ready:

```bash
kubectl -n oauth-mtls-lab wait \
  --for=condition=Ready pod/oauth-client \
  --timeout=10m

kubectl -n oauth-mtls-lab get pod oauth-client -o wide
```

Ready means only that the utility container is alive. Run the shared OAuth
test matrix to prove TLS identity, token acquisition, issuer/audience
validation, Kafka authentication, and the controlled failures.
