# Kafka and KRaft mTLS test matrix

This guide explains the certificate roles in this lab and provides small tests
for Kafka listener mTLS. Run mutation tests only in this pre-production lab.

## 1. Correct certificate mental model

`kafka.yaml` references the component Secret at `spec.tls.secretRef`:

```yaml
spec:
  tls:
    secretRef: tls-kafka
```

`tls-kafka` is Kafka's component identity, not only a client certificate:

- when Connect, Schema Registry, Control Center, or an administrator connects
  to Kafka, Kafka presents it as the **server certificate**;
- when one broker connects to another broker or Kafka connects to KRaft, Kafka
  can present the same dual-role leaf as its **client certificate**;
- `fullchain.pem` contains Kafka's leaf certificate and, when applicable, its
  intermediate chain;
- `privkey.pem` is the matching private key. It is mounted into Kafka but is
  never transmitted to the TLS peer;
- `cacerts.pem` is the trust bundle Kafka uses to validate certificates
  presented by peers. It is not Kafka's identity.

The lab-generated Kafka certificate contains both `serverAuth` and
`clientAuth`. The CA's signature on Kafka's leaf certificate is what lets a
peer that trusts that CA validate the Kafka identity.

## 2. Which certificate supplies the principal

For a connection coming into a Kafka listener, Kafka validates the
**client certificate** and derives the principal from that certificate's
X.500 Subject DN. The listener configuration then shortens it with:

```yaml
principalMappingRules:
  - 'RULE:.*CN[ ]*=[ ]*([a-zA-Z0-9._-]+).*/$1/'
  - DEFAULT
```

Examples:

| Incoming client certificate | Kafka principal after mapping |
|---|---|
| `CN=connect,O=CFK Learning Lab` | `connect` |
| `CN=schemaregistry,O=CFK Learning Lab` | `schemaregistry` |
| `CN=kafka-admin,O=CFK Learning Lab` | `kafka-admin` |
| No certificate in `requested` mode | `ANONYMOUS` |

Kafka's server certificate is validated by the client for CA trust and DNS
hostname. It is not the source of the incoming client's principal. During
inter-broker communication, the initiating broker is the client, so its Kafka
certificate also supplies the client principal.

Principal mapping identifies the peer; it does not decide whether that peer is
allowed to read, write, or administer Kafka. That requires Kafka ACLs or
Confluent RBAC, which this lab does not enable.

## 3. `required` versus `requested`

| Listener setting | Client sends no certificate | Client sends a valid trusted certificate | Client sends an invalid certificate |
|---|---|---|---|
| `required` | TLS handshake fails | TLS succeeds with the mapped principal | TLS handshake fails |
| `requested` | TLS may succeed as `ANONYMOUS` | TLS succeeds with the mapped principal | TLS handshake fails; no anonymous fallback |

An invalid certificate includes an untrusted issuer, expiry, a not-yet-valid
date, or an unsuitable client-authentication purpose. Exact errors depend on
the TLS version and Java runtime. Common evidence includes:

- client: `SslAuthenticationException`, `SSLHandshakeException`,
  `certificate_required`, `bad_certificate`, `unknown_ca`, or
  `certificate_expired`;
- broker: `Failed authentication` or `SSL handshake failed`;
- valid identity but denied permission: `TopicAuthorizationException` or
  `ClusterAuthorizationException`. This is authorization, not TLS failure.

Use `required` for this lab's final state and for production. Use `requested`
only as a deliberately time-limited migration experiment.

## 4. Current listener boundaries

| Boundary | Port | Current protection |
|---|---:|---|
| Kafka internal listener | 9071 | TLS plus required mTLS |
| Kafka replication listener | 9072 | TLS plus required mTLS |
| KRaft controller listener | 9074 | TLS plus required mTLS |
| Embedded Kafka REST | 8090 | Server-authenticated HTTPS only |

There is no external Kafka listener in this lab. Connect, Schema Registry, and
Control Center REST endpoints also use server-authenticated HTTPS; this guide
does not claim that those REST endpoints require client certificates.

## 5. Run the safe automated tests

Restore the safety variables in a Bash terminal:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"

test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
kubectl -n "$MTLS_NAMESPACE" wait \
  --for=condition=Ready pod/mtls-client --timeout=5m
```

Confirm that both Kafka listeners remain mandatory:

```bash
kubectl -n "$MTLS_NAMESPACE" get kafka kafka \
  -o jsonpath='internal={.spec.listeners.internal.authentication.mtls.sslClientAuthentication}{"\n"}replication={.spec.listeners.replication.authentication.mtls.sslClientAuthentication}{"\n"}'
```

Expected:

```text
internal=required
replication=required
```

Run the existing positive and negative tests:

```bash
production-mtls/02-security/scripts/verify-live-mtls.sh
```

This proves:

1. trusted `CN=kafka-admin` succeeds;
2. a missing client certificate fails while the listener is `required`;
3. a self-signed certificate from an untrusted CA fails;
4. the valid client still succeeds after both rejected connections.

Collect corresponding broker evidence without exposing Secret contents:

```bash
kubectl -n "$MTLS_NAMESPACE" logs \
  -l app=kafka -c kafka --since=10m --prefix |
  grep -Ei 'ssl|handshake|authentication failed|failed authentication|certificate' || true
```

## 6. Optional `requested` experiment

This test temporarily weakens only Kafka's internal listener. Keep replication
and KRaft on `required`. Do not perform this on a production cluster.

Run this complete block from the repository root. Its best-effort exit trap
keeps restoration armed until Kafka has reconciled and all mandatory-mTLS
tests pass. No shell trap can recover from `SIGKILL`, laptop loss, or an
unavailable Kubernetes API; always run the emergency recovery block that
follows after any interruption.

```bash
(
  set -Eeuo pipefail

  export MTLS_NAMESPACE=production-mtls
  export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
  export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"

  test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
  changed=no

  wait_for_kafka() {
    local target_generation phase observed ready
    target_generation=$(kubectl --context "$EXPECTED_CONTEXT" \
      -n "$MTLS_NAMESPACE" get kafka kafka \
      -o jsonpath='{.metadata.generation}')

    for ((attempt=1; attempt<=180; attempt++)); do
      phase=$(kubectl --context "$EXPECTED_CONTEXT" \
        -n "$MTLS_NAMESPACE" get kafka kafka \
        -o jsonpath='{.status.phase}')
      observed=$(kubectl --context "$EXPECTED_CONTEXT" \
        -n "$MTLS_NAMESPACE" get kafka kafka \
        -o jsonpath='{.status.observedGeneration}')
      ready=$(kubectl --context "$EXPECTED_CONTEXT" \
        -n "$MTLS_NAMESPACE" get kafka kafka \
        -o jsonpath='{.status.readyReplicas}')

      if [ "$phase" = RUNNING ] && \
         [ "$observed" = "$target_generation" ] && [ "$ready" = 3 ]; then
        return 0
      fi

      sleep 10
    done

    echo 'ERROR: Kafka did not reconcile within 30 minutes.' >&2
    return 1
  }

  restore_required() {
    [ "$changed" = yes ] || return 0
    echo 'Restoring the internal listener to required mTLS.'
    for ((restore_attempt=1; restore_attempt<=3; restore_attempt++)); do
      if kubectl --context "$EXPECTED_CONTEXT" \
        -n "$MTLS_NAMESPACE" patch kafka kafka --type=merge \
        -p '{"spec":{"listeners":{"internal":{"authentication":{"mtls":{"sslClientAuthentication":"required"}}}}}}' \
        >/dev/null; then
        return 0
      fi
      sleep 5
    done

    echo 'ERROR: automatic restoration failed after three attempts.' >&2
    echo 'Restore spec.listeners.internal.authentication.mtls.sslClientAuthentication to required immediately.' >&2
    return 1
  }

  trap restore_required EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  trap 'exit 129' HUP

  current_mode=$(kubectl --context "$EXPECTED_CONTEXT" \
    -n "$MTLS_NAMESPACE" get kafka kafka \
    -o jsonpath='{.spec.listeners.internal.authentication.mtls.sslClientAuthentication}')
  [ "$current_mode" = required ] || {
    echo "ERROR: expected current mode required, found $current_mode" >&2
    exit 1
  }

  printf 'Type TEST-requested to continue: '
  IFS= read -r confirmation
  [ "$confirmation" = TEST-requested ] || exit 1

  changed=yes
  kubectl --context "$EXPECTED_CONTEXT" \
    -n "$MTLS_NAMESPACE" patch kafka kafka --type=merge \
    -p '{"spec":{"listeners":{"internal":{"authentication":{"mtls":{"sslClientAuthentication":"requested"}}}}}}'

  wait_for_kafka

  kubectl --context "$EXPECTED_CONTEXT" \
    -n "$MTLS_NAMESPACE" exec mtls-client -- \
    timeout 30s kafka-topics \
    --bootstrap-server "kafka.$MTLS_NAMESPACE.svc.cluster.local:9071" \
    --command-config /mnt/client/trust-only.properties \
    --list

  echo 'PASS: the certificate-less TLS client connected in requested mode.'

  restore_required
  wait_for_kafka

  production-mtls/02-security/scripts/verify-live-mtls.sh
  production-mtls/02-security/scripts/health-gate.sh

  changed=no
  trap - EXIT INT TERM HUP
)
```

In this lab, the certificate-less topic-list command can succeed because no
ACL or RBAC authorizer is enabled. With authorization enabled, the TLS
connection could still succeed as `ANONYMOUS` while the Kafka operation is
denied.

After any interruption, run this recovery block even if the trap appeared to
succeed:

```bash
export MTLS_NAMESPACE=production-mtls
export PKI_ROOT="$HOME/.cfk-pki/$MTLS_NAMESPACE"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"

kubectl --context "$EXPECTED_CONTEXT" \
  -n "$MTLS_NAMESPACE" patch kafka kafka --type=merge \
  -p '{"spec":{"listeners":{"internal":{"authentication":{"mtls":{"sslClientAuthentication":"required"}}}}}}'

recovered=no
for ((attempt=1; attempt<=180; attempt++)); do
  generation=$(kubectl --context "$EXPECTED_CONTEXT" \
    -n "$MTLS_NAMESPACE" get kafka kafka \
    -o jsonpath='{.metadata.generation}')
  observed=$(kubectl --context "$EXPECTED_CONTEXT" \
    -n "$MTLS_NAMESPACE" get kafka kafka \
    -o jsonpath='{.status.observedGeneration}')
  phase=$(kubectl --context "$EXPECTED_CONTEXT" \
    -n "$MTLS_NAMESPACE" get kafka kafka \
    -o jsonpath='{.status.phase}')
  ready=$(kubectl --context "$EXPECTED_CONTEXT" \
    -n "$MTLS_NAMESPACE" get kafka kafka \
    -o jsonpath='{.status.readyReplicas}')
  mode=$(kubectl --context "$EXPECTED_CONTEXT" \
    -n "$MTLS_NAMESPACE" get kafka kafka \
    -o jsonpath='{.spec.listeners.internal.authentication.mtls.sslClientAuthentication}')

  if [ "$mode" = required ] && [ "$generation" = "$observed" ] && \
     [ "$phase" = RUNNING ] && [ "$ready" = 3 ]; then
    recovered=yes
    break
  fi

  sleep 10
done

[ "$recovered" = yes ] || {
  echo 'ERROR: Kafka did not recover mandatory mTLS within 30 minutes.' >&2
  exit 1
}

printf 'internal listener mode=%s\n' "$mode"

test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT" || {
  echo "Mandatory mTLS is restored, but switch kubectl to $EXPECTED_CONTEXT before running the verification scripts." >&2
  exit 1
}

production-mtls/02-security/scripts/verify-live-mtls.sh
production-mtls/02-security/scripts/health-gate.sh
```

## 7. Additional edge cases

| Test case | Expected result | Important lesson |
|---|---|---|
| Trusted client certificate with expected CN | TLS succeeds | CA trust and proof of private-key possession authenticate the identity |
| No client certificate with `required` | TLS handshake fails | Mandatory mTLS is enforced |
| No client certificate with `requested` | TLS succeeds as `ANONYMOUS` | `requested` is not mandatory authentication |
| Untrusted or self-signed client certificate | TLS handshake fails | Kafka cannot build the client trust chain |
| Expired or not-yet-valid client certificate | TLS handshake fails | Certificate time validity is enforced |
| Certificate lacks `clientAuth` EKU | TLS handshake fails | A server-only leaf is unsuitable as a client identity |
| Certificate and private key do not match | Client setup or handshake fails | The client cannot prove possession of the certified key |
| Client trusts the wrong CA | Client rejects Kafka's server certificate | Trust is mutual and directional |
| Client verifies a DNS name absent from Kafka SANs | Client hostname verification fails | CA trust alone does not prove the intended server hostname |
| Trusted certificate with `CN=unknown-test` | mTLS succeeds as `unknown-test` | Authorization must separately deny unwanted trusted principals |
| Valid principal denied by ACL/RBAC | TLS succeeds; Kafka returns an authorization error | Authentication and authorization are different layers |

Use disposable client certificates for expiry, wrong-EKU, mismatched-key, and
unknown-CN tests. Never deliberately expire or corrupt the live Kafka or KRaft
certificate.

## 8. Separate future exercises

Do not combine these with a basic leaf-certificate test:

- CA trust rotation;
- certificate revocation with CRL or OCSP;
- REST endpoint mTLS;
- external-listener certificates and DNS;
- Kafka ACL or Confluent RBAC authorization.

## Official references

- [Configure Kafka and KRaft mTLS with CFK](https://docs.confluent.io/operator/current/co-authenticate-kafka.html#mtls-authentication)
- [Confluent TLS authentication behavior](https://docs.confluent.io/platform/current/security/authentication/mutual-tls/overview.html)
- [TLS principal mapping rules](https://docs.confluent.io/platform/current/security/authentication/mutual-tls/tls-principal-mapping.html)
- [mTLS principals and `ANONYMOUS`](https://docs.confluent.io/platform/current/security/authorization/rbac/configure-mtls-rbac.html)
