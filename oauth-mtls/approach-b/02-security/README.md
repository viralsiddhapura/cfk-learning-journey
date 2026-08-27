# Approach B security material

The shared setup owns the lab CA, Keycloak HTTPS identity, OAuth clients, and
the composite Java truststore. This branch adds only the material required by
the listener on the existing Kafka cluster.

## Kubernetes Secrets in `production-mtls`

| Secret | Keys | Purpose |
|---|---|---|
| `tls-kafka-oauth` | `fullchain.pem`, `privkey.pem`, `cacerts.pem` | Server identity for the OAuth listener on `9094` |
| `idp-jvm-truststore` | `truststore.jks`, `ca.pem` | Lets the Kafka JVM validate Keycloak's private-CA HTTPS certificate |

`tls-kafka-oauth` is not a Kafka client certificate. OAuth clients present a
JWT, not this private key. The listener certificate SANs cover the bootstrap
Service and the broker headless-Service names.

The Java truststore must be the composite truststore built by the shared
setup: the Confluent image's default CA set plus the lab CA. Replacing it with
a CA-only truststore can break an unrelated outbound HTTPS dependency.

The CA signing key stays outside Kubernetes and Git. Run all scripts through
`bash`; executable file mode is not required:

```bash
bash oauth-mtls/approach-b/02-security/scripts/preflight.sh
bash oauth-mtls/approach-b/02-security/scripts/generate-listener-certificate.sh generation-1
bash oauth-mtls/approach-b/02-security/scripts/publish-secrets.sh generation-1
```

The publish script refuses to overwrite a Secret it does not own and refuses
to proceed if the live Kafka object changed after preflight.
