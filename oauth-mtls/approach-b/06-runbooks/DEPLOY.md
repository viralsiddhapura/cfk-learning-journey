# Deploy Approach B

This runbook adds a TLS-protected OAuth listener to the healthy
`production-mtls` Kafka cluster. It causes a controlled sequential broker
roll. Run it only in an approved maintenance window.

Approach B assumes the shared Keycloak/PKI setup is complete. It does not
change the CFK operator watch list and does not deploy another Kafka or KRaft
cluster.

## 1. Pin this terminal to the intended cluster

From the `cfk-learning-journey` repository root:

```bash
export LAB_NS=oauth-mtls-lab
export EXISTING_NS=production-mtls
export KAFKA_NAME=kafka
export CFK_NS=cfk-system
export CFK_RELEASE=confluent-operator
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
export CP_IMAGE=docker.io/confluentinc/cp-server:7.9.8
```

Confirm the context rather than assuming it:

```bash
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
test "$(cat "$PKI_ROOT/kube-context.id")" = "$EXPECTED_CONTEXT"
kubectl cluster-info
kubectl get nodes -o wide
```

Stop if either `test` returns nonzero.

## 2. Complete and verify the shared setup

Follow `oauth-mtls/shared/02-security/README.md` and
`oauth-mtls/shared/06-runbooks/DEPLOY-KEYCLOAK.md` to create the namespace, CA,
Keycloak certificate, composite Java truststore, Keycloak realm, OAuth client
Secrets, and HTTPS Keycloak StatefulSet.

Approach B needs no Helm upgrade. `oauth-mtls-lab` contains no CFK custom
resource in this branch.

In one terminal, keep this port-forward running:

```bash
kubectl -n "$LAB_NS" port-forward service/keycloak 8443:8443
```

From another terminal, verify the canonical issuer and JWKS endpoint:

```bash
KEYCLOAK_HOST="keycloak.$LAB_NS.svc.cluster.local"
OAUTH_ISSUER="https://$KEYCLOAK_HOST:8443/realms/cfk-oauth"

curl --fail --silent --show-error \
  --cacert "$PKI_ROOT/ca/ca.pem" \
  --resolve "$KEYCLOAK_HOST:8443:127.0.0.1" \
  "$OAUTH_ISSUER/.well-known/openid-configuration" |
  jq '{issuer, token_endpoint, jwks_uri}'

curl --fail --silent --show-error \
  --cacert "$PKI_ROOT/ca/ca.pem" \
  --resolve "$KEYCLOAK_HOST:8443:127.0.0.1" \
  "$OAUTH_ISSUER/protocol/openid-connect/certs" |
  jq '.keys[] | {kid, kty, alg, use}'
```

The issuer must exactly equal:

```text
https://keycloak.oauth-mtls-lab.svc.cluster.local:8443/realms/cfk-oauth
```

## 3. Run the authoritative preflight

```bash
bash oauth-mtls/approach-b/02-security/scripts/preflight.sh
```

This must end with `PASS`. It also writes these files outside Git:

```text
$PKI_ROOT/approach-b/preflight.tsv
$PKI_ROOT/approach-b/pods.before.tsv
$PKI_ROOT/approach-b/pvcs.before.tsv
```

The script intentionally stops if the live Kafka spec does not match
`production-mtls/03-components/kafka.yaml`. Resolve the drift; do not bypass
the test.

## 4. Generate the listener identity

Choose a new immutable generation name:

```bash
export OAUTH_GENERATION="generation-1-$(date -u +%Y%m%dT%H%M%SZ)"

bash \
  oauth-mtls/approach-b/02-security/scripts/generate-listener-certificate.sh \
  "$OAUTH_GENERATION"
```

The private key remains below:

```text
$PKI_ROOT/approach-b/releases/$OAUTH_GENERATION/kafka-oauth-listener
```

Inspect the certificate without displaying the key:

```bash
openssl x509 \
  -in "$PKI_ROOT/approach-b/releases/$OAUTH_GENERATION/kafka-oauth-listener/fullchain.pem" \
  -noout -subject -issuer -serial -dates -ext subjectAltName
```

## 5. Publish the two overlay Secrets

```bash
bash oauth-mtls/approach-b/02-security/scripts/publish-secrets.sh \
  "$OAUTH_GENERATION"
```

Confirm names and keys without decoding their values:

```bash
for secret_name in tls-kafka-oauth idp-jvm-truststore
do
  kubectl -n "$EXISTING_NS" get secret "$secret_name" -o json |
    jq '{name: .metadata.name,
         owner: .metadata.labels["app.kubernetes.io/managed-by"],
         generation: .metadata.annotations["cfk-learning.confluent.io/generation"],
         keys: (.data | keys)}'
done
```

## 6. Server-validate and review the complete Kafka variant

```bash
export APPROACH_B_KAFKA=oauth-mtls/approach-b/03-components/kafka.yaml

kubectl apply --dry-run=server -f "$APPROACH_B_KAFKA"

set +e
kubectl diff -f "$APPROACH_B_KAFKA"
diff_rc=$?
set -e

echo "kubectlDiffExit=$diff_rc"
test "$diff_rc" -eq 1
```

Exit `1` means a difference was found, which is expected before the first
apply. Exit greater than `1` is an error.

Review the complete diff. It may add only:

- one `idp-jvm-truststore` Secret volume;
- one read-only `/mnt/idp-trust` mount;
- custom listener `oauth` on port `9094`;
- three Java truststore properties;
- one exact `oauthbearer.allowed.urls` JWKS property;
- CFK-generated StatefulSet/Service configuration derived from those fields.

Stop if it changes replica counts, PVC templates, storage, broker IDs,
internal or replication mTLS, Kafka-to-KRaft mTLS, metric reporter, or any
unrelated JVM option.

## 7. Apply the sole Approach B Kafka source

The following prompt prevents an accidental paste from starting a roll:

```bash
apply_approach_b_kafka() {
  printf 'Type APPLY-oauth-listener to start the Kafka roll: '
  IFS= read -r confirmation
  test "$confirmation" = APPLY-oauth-listener || {
    echo 'Aborted.' >&2
    return 1
  }

  kubectl apply -f "$APPROACH_B_KAFKA"
}

apply_approach_b_kafka
```

From this point until rollback, do not apply
`production-mtls/03-components/kafka.yaml`.

Watch CFK in another terminal:

```bash
kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -w
```

Wait for the **entire** CFK partitioned roll, not one partition:

```bash
bash oauth-mtls/approach-b/02-security/scripts/wait-kafka-roll.sh enable
```

The script requires all brokers on one final revision, new Pod UIDs, unchanged
PVC/PV identities, the original production mTLS health gate, and Service port
`9094`.

## 8. Allow and configure the cross-namespace test client

The current production policy isolates ingress, so apply the additive rule:

```bash
kubectl apply --dry-run=server \
  -f oauth-mtls/approach-b/04-policies/allow-oauth-lab-to-kafka.yaml

kubectl apply \
  -f oauth-mtls/approach-b/04-policies/allow-oauth-lab-to-kafka.yaml
```

This policy adds ingress only. Do not introduce a narrow Kafka Egress policy:
doing so would activate egress isolation and could block broker, KRaft, DNS,
or monitoring traffic. If the cluster later adopts a complete Egress policy,
merge Keycloak TCP `8443` and DNS into that complete design.

Apply the branch endpoint settings and common OAuth client:

```bash
kubectl apply \
  -f oauth-mtls/approach-b/05-workloads/oauth-test-settings.yaml

kubectl apply \
  -f oauth-mtls/shared/05-workloads/oauth-client.yaml

kubectl -n "$LAB_NS" wait \
  --for=condition=Ready pod/oauth-client \
  --timeout=10m
```

## 9. Prove TLS and OAuth

Inspect the listener's TLS identity. This sends no client certificate because
the listener uses OAuth, not mTLS:

```bash
kubectl -n "$LAB_NS" exec oauth-client -- sh -ec '
  host=kafka.production-mtls.svc.cluster.local
  openssl s_client \
    -connect "$host:9094" \
    -servername "$host" \
    -verify_hostname "$host" \
    -verify_return_error \
    -CAfile /mnt/trust/ca.pem \
    </dev/null 2>/dev/null |
  openssl x509 -noout -subject -issuer -serial -dates -fingerprint -sha256
'
```

Run an authenticated Kafka request:

```bash
kubectl -n "$LAB_NS" exec oauth-client -- \
  timeout 30s kafka-topics \
  --bootstrap-server kafka.production-mtls.svc.cluster.local:9094 \
  --command-config /mnt/config/client.properties \
  --list

echo "positiveExit=$?"
```

Expected: topic names and exit `0`. The common OAuth test matrix contains the
wrong-secret and wrong-audience negative tests. Run both before considering
the branch verified.

Correlate broker and Keycloak evidence:

```bash
kubectl -n "$EXISTING_NS" logs -l app=kafka -c kafka \
  --since=10m --prefix=true |
  grep -Ei 'oauth|sasl|authentication|jwt|jwks|principal|error|exception' || true

kubectl -n "$LAB_NS" logs statefulset/keycloak -c keycloak \
  --since=10m |
  grep -Ei 'token|client|login|error|warn' || true
```

Successful authentication is not authorization. This lab deliberately has no
Kafka ACL or Confluent RBAC enforcement.
