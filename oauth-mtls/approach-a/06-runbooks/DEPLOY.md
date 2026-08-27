# Deploy Approach A end to end

Run every command from the `cfk-learning-journey` repository root. Approach A
is intentionally fixed to namespace `oauth-mtls-lab`, CFK `3.3.0`, chart
`0.1718.10`, and Confluent Platform `7.9.8`.

Do not continue past a failed check. Never solve a context, certificate, or
authentication failure by disabling TLS verification.

## 1. Preflight and pin the cluster

```bash
kubectl version --client
helm version
docker version
openssl version
keytool -help >/dev/null
jq --version

export LAB_NS=oauth-mtls-lab
export CFK_NS=cfk-system
export CFK_RELEASE=confluent-operator
export CFK_CHART_VERSION=0.1718.10
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"

test "$LAB_NS" = oauth-mtls-lab
test "$CFK_NS" = cfk-system
kubectl cluster-info
kubectl get nodes -o wide
kubectl get storageclass standard
```

If this is a new lab, inspect the current context and pin it outside Git:

```bash
export EXPECTED_CONTEXT="$(kubectl config current-context)"
printf 'intended context=%s\n' "$EXPECTED_CONTEXT"

install -d -m 700 "$PKI_ROOT"
printf '%s\n' "$EXPECTED_CONTEXT" > "$PKI_ROOT/kube-context.id"
chmod 600 "$PKI_ROOT/kube-context.id"
```

If the context file already exists, do not overwrite it. Verify it:

```bash
echo "savedContext=$(cat "$PKI_ROOT/kube-context.id")"
echo "currentContext=$(kubectl config current-context)"

test "$(kubectl config current-context)" = \
  "$(cat "$PKI_ROOT/kube-context.id")"
```

## 2. Create the shared namespace

```bash
kubectl apply --dry-run=server \
  -f oauth-mtls/shared/00-platform/namespace.yaml

kubectl apply \
  -f oauth-mtls/shared/00-platform/namespace.yaml

kubectl get namespace "$LAB_NS"
```

If the namespace already contains a Keycloak PVC or OAuth Secrets, treat this
as a resume. Do not regenerate its identities.

## 3. Extend the existing operator scope

Do not install another CFK operator and do not replace the live namespace list
with a static value.

```bash
helm repo add confluentinc https://packages.confluent.io/helm
helm repo update confluentinc

oauth-mtls/approach-a/01-operator/scripts/manage-watch-scope.sh show
oauth-mtls/approach-a/01-operator/scripts/manage-watch-scope.sh add
```

Verify the result:

```bash
helm get values "$CFK_RELEASE" -n "$CFK_NS" -o json |
  jq '{namespaced,namespaceList}'

kubectl -n "$CFK_NS" get deployment,pod -l app=confluent-operator
```

The final `namespaceList` must contain `oauth-mtls-lab` and every namespace
that was present before the change.

## 4. Prepare shared PKI and OAuth credentials

For a fresh lab, follow
`oauth-mtls/shared/02-security/README.md`. The command sequence is:

```bash
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
export GEN1="generation-1-$(date -u +%Y%m%dT%H%M%SZ)"

oauth-mtls/shared/02-security/scripts/generate-cfk-pki.sh "$GEN1"
oauth-mtls/shared/02-security/scripts/generate-keycloak-leaf.sh
oauth-mtls/shared/02-security/scripts/build-idp-truststore.sh

printf '%s\n' "$GEN1" > "$PKI_ROOT/generation-1.id"
chmod 600 "$PKI_ROOT/generation-1.id"

oauth-mtls/shared/02-security/scripts/publish-shared-secrets.sh
```

For a resumed lab, do not run those commands again. Inspect the existing
generation and Secrets instead:

```bash
export GEN1="$(cat "$PKI_ROOT/generation-1.id")"

kubectl -n "$LAB_NS" get secret \
  keycloak-https-tls idp-jvm-truststore oauth-client-truststore \
  keycloak-bootstrap oauth-kafka-cli oauth-wrong-audience

openssl verify \
  -CAfile "$PKI_ROOT/ca/ca.pem" \
  -purpose sslserver \
  "$PKI_ROOT/keycloak/keycloak.crt"
```

`publish-shared-secrets.sh` deliberately refuses to replace persisted
Keycloak bootstrap/OAuth identities.

## 5. Deploy and validate Keycloak

```bash
kubectl apply --dry-run=server \
  -f oauth-mtls/shared/03-components/keycloak-realm.yaml \
  -f oauth-mtls/shared/03-components/keycloak.yaml

kubectl apply \
  -f oauth-mtls/shared/03-components/keycloak-realm.yaml \
  -f oauth-mtls/shared/03-components/keycloak.yaml

kubectl -n "$LAB_NS" wait \
  --for=create pod/keycloak-0 \
  --timeout=10m

kubectl -n "$LAB_NS" wait \
  --for=condition=Ready pod/keycloak-0 \
  --timeout=10m

kubectl -n "$LAB_NS" get pod,service,endpoints,pvc -o wide
kubectl -n "$LAB_NS" logs keycloak-0 -c keycloak --tail=200
```

Before deploying Kafka, complete both shared checks:

- `oauth-mtls/shared/06-runbooks/DEPLOY-KEYCLOAK.md`;
- `oauth-mtls/shared/06-runbooks/KEYCLOAK-TOKEN-VALIDATION.md`.

The discovery document's `issuer`, `token_endpoint`, and `jwks_uri` must use
the canonical internal HTTPS hostname.

## 6. Publish the CFK component TLS Secrets

```bash
export GEN1="$(cat "$PKI_ROOT/generation-1.id")"

oauth-mtls/approach-a/02-security/scripts/publish-cfk-tls.sh "$GEN1"

kubectl -n "$LAB_NS" get secret \
  tls-kraftcontroller tls-kafka idp-jvm-truststore
```

Expected keys:

```bash
for SECRET_NAME in tls-kraftcontroller tls-kafka
do
  kubectl -n "$LAB_NS" get secret "$SECRET_NAME" -o json |
    jq -r '.data | keys[]'
done
```

Each must contain `cacerts.pem`, `fullchain.pem`, and `privkey.pem`.

## 7. Deploy KRaft first

```bash
kubectl apply --dry-run=server \
  -f oauth-mtls/approach-a/03-components/kraftcontroller.yaml

kubectl apply \
  -f oauth-mtls/approach-a/03-components/kraftcontroller.yaml

kubectl -n "$LAB_NS" wait \
  --for=create pod/kraftcontroller-0 \
  --timeout=10m

kubectl -n "$LAB_NS" wait \
  --for=condition=Ready pod/kraftcontroller-0 \
  --timeout=15m

kubectl -n "$LAB_NS" get kraftcontroller,pod,pvc -o wide
```

If it is not Ready, stop before Kafka:

```bash
kubectl -n "$LAB_NS" describe kraftcontroller kraftcontroller
kubectl -n "$LAB_NS" describe pod kraftcontroller-0
kubectl -n "$LAB_NS" logs kraftcontroller-0 \
  -c config-init-container --tail=200
kubectl -n "$LAB_NS" logs kraftcontroller-0 \
  -c kraftcontroller --tail=300
kubectl -n "$LAB_NS" get events \
  --sort-by=.metadata.creationTimestamp | tail -50
```

## 8. Deploy Kafka second

```bash
kubectl apply --dry-run=server \
  -f oauth-mtls/approach-a/03-components/kafka.yaml

kubectl apply \
  -f oauth-mtls/approach-a/03-components/kafka.yaml

kubectl -n "$LAB_NS" wait \
  --for=create pod/kafka-0 \
  --timeout=10m

kubectl -n "$LAB_NS" wait \
  --for=condition=Ready pod/kafka-0 \
  --timeout=20m

kubectl -n "$LAB_NS" get kafka,kraftcontroller,pod,service,pvc -o wide
```

Confirm the OAuth service port and inspect startup evidence:

```bash
kubectl -n "$LAB_NS" get service kafka \
  -o jsonpath='{range .spec.ports[*]}{.name}{"\t"}{.port}{"\n"}{end}'

kubectl -n "$LAB_NS" logs kafka-0 -c kafka --tail=300 |
  grep -Ei 'oauth|9094|jwks|started|error|exception'
```

The expected bootstrap endpoint is:

```text
kafka.oauth-mtls-lab.svc.cluster.local:9094
```

If Kafka is not Ready, collect evidence before changing YAML:

```bash
kubectl -n "$LAB_NS" describe kafka kafka
kubectl -n "$LAB_NS" describe pod kafka-0
kubectl -n "$LAB_NS" logs kafka-0 \
  -c config-init-container --tail=200
kubectl -n "$LAB_NS" logs kafka-0 -c kafka --tail=300
kubectl -n "$LAB_NS" logs kafka-0 -c kafka \
  --previous --tail=300 || true
kubectl -n "$CFK_NS" logs -l app=confluent-operator \
  --all-containers --since=15m --prefix=true
```

## 9. Deploy the OAuth test client

```bash
kubectl apply --dry-run=server \
  -f oauth-mtls/approach-a/05-workloads/oauth-test-settings.yaml

kubectl apply \
  -f oauth-mtls/approach-a/05-workloads/oauth-test-settings.yaml

kubectl apply --dry-run=client \
  -f oauth-mtls/shared/05-workloads/oauth-client.yaml

kubectl apply \
  -f oauth-mtls/shared/05-workloads/oauth-client.yaml

kubectl -n "$LAB_NS" wait \
  --for=condition=Ready pod/oauth-client \
  --timeout=10m
```

## 10. Prove the complete path

Run every test in:

```text
oauth-mtls/shared/06-runbooks/OAUTH-KAFKA-TEST-MATRIX.md
```

At minimum, prove:

1. Keycloak's TLS hostname and chain;
2. token issuance for `kafka-cli`;
3. Kafka listener TLS hostname and chain;
4. successful topic list/create/produce/consume with SASL/OAUTHBEARER;
5. failure with a wrong OAuth client secret;
6. failure with a validly signed token whose audience is not `kafka`;
7. correlated evidence in the client, Kafka, and Keycloak logs.

Only after the baseline passes should you optionally apply
`04-policies/network-policy.yaml` and repeat the test matrix.
