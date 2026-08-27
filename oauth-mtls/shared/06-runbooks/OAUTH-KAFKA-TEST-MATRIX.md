# OAuth over TLS Kafka test matrix

Run these tests only after completing Approach A or B and deploying the shared
OAuth client Pod.

## Evidence matrix

| Test | Variable changed | Expected result | What it proves |
|---|---|---|---|
| TLS server identity | None | Certificate chain and hostname pass | Kafka listener encryption/server identity |
| Valid OAuth client | None | `kafka-topics --list` exits 0 | End-to-end token acquisition and JWT validation |
| No TLS client key | Inspect mounts/profile | No keystore is present | Listener uses OAuth, not mTLS, for client identity |
| Wrong client secret | Client secret only | Keycloak rejects token request | Client authentication at Keycloak |
| Wrong audience | JWT `aud` only | Kafka rejects token | Kafka resource-server audience enforcement |

## Positive command

```bash
kubectl -n oauth-mtls-lab exec oauth-client -c client -- sh -ec '
  timeout 45s kafka-topics \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --command-config /mnt/config/client.properties \
    --list
'
```

Create, produce, and consume:

```bash
kubectl -n oauth-mtls-lab exec oauth-client -c client -- sh -ec '
  kafka-topics \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --command-config /mnt/config/client.properties \
    --create --if-not-exists \
    --topic oauth-lab-topic \
    --partitions 1 \
    --replication-factor 1

  printf "oauth-record-1\noauth-record-2\noauth-record-3\n" |
    kafka-console-producer \
      --bootstrap-server "$KAFKA_BOOTSTRAP" \
      --producer.config /mnt/config/client.properties \
      --topic oauth-lab-topic

  timeout 45s kafka-console-consumer \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --consumer.config /mnt/config/client.properties \
    --topic oauth-lab-topic \
    --from-beginning \
    --max-messages 3 \
    --property print.partition=true \
    --property print.offset=true \
    --property print.value=true
'
```

For the controlled negative scripts and broker/Keycloak log correlation, use
sections 12.4–12.6 of `doc/oauth-mtls/README.md`. An exit `124` only proves a
timeout; it is inconclusive unless correlated authentication evidence is also
present.

