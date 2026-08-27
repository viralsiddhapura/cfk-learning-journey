# Approach A security material

Approach A combines two independent authentication paths:

| Connection | Transport | Authentication |
|---|---|---|
| Kafka broker to KRaft controller | TLS | mandatory mTLS |
| Broker/internal traffic | TLS | mandatory mTLS |
| OAuth client to Kafka `oauth:9094` | TLS | SASL/OAUTHBEARER JWT |
| Kafka and OAuth client to Keycloak | TLS | server certificate validation |
| OAuth client to Keycloak token endpoint | TLS | OAuth client ID and secret |

The common CA, Keycloak leaf, Keycloak realm credentials, composite JVM
truststore, and trust-only OAuth client Secret are owned by
`oauth-mtls/shared/02-security`. Follow that directory's README first.

This directory adds only the Kafka and KRaft PEM Secrets required by the clean
cluster. Generate the PKI outside Git, then publish the selected generation:

```bash
export LAB_NS=oauth-mtls-lab
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"
export GEN1="$(cat "$PKI_ROOT/generation-1.id")"

oauth-mtls/approach-a/02-security/scripts/publish-cfk-tls.sh "$GEN1"
```

The script expects these off-repository files:

```text
$PKI_ROOT/releases/$GEN1/kraftcontroller/fullchain.pem
$PKI_ROOT/releases/$GEN1/kraftcontroller/privkey.pem
$PKI_ROOT/releases/$GEN1/kraftcontroller/cacerts.pem
$PKI_ROOT/releases/$GEN1/kafka/fullchain.pem
$PKI_ROOT/releases/$GEN1/kafka/privkey.pem
$PKI_ROOT/releases/$GEN1/kafka/cacerts.pem
```

It verifies certificate chains, EKU purposes, DNS SANs, key pairs, expiry, and
the pinned Kubernetes context before publishing:

- `tls-kraftcontroller`;
- `tls-kafka`.

Each Kubernetes Secret contains `fullchain.pem`, `privkey.pem`, and
`cacerts.pem`, which is the format expected by CFK's component-level
`spec.tls.secretRef`.

## Important boundaries

- Never commit generated PEM keys, OAuth credentials, JWTs, JKS files, or
  rendered Kubernetes Secret YAML.
- The CA private key and its passphrase stay outside Kubernetes.
- `idp-jvm-truststore` contains public trust anchors, not Kafka's private key.
- `oauth-client-truststore` is trust-only. It intentionally has no TLS client
  identity because the custom listener authenticates JWTs, not client
  certificates.
- Keycloak realm import is one-time. Updating an OAuth Kubernetes Secret does
  not update a client secret already stored in Keycloak's database.
- A different certificate fingerprint is treated as rotation and is rejected.
  Use a separately reviewed health-gated rotation procedure; this initial
  publication wrapper does not rotate a running cluster.
