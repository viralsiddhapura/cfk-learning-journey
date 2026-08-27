# Deploy the shared HTTPS Keycloak

Complete this once, before either Kafka approach.

## 1. Pin the target

```bash
export LAB_NS=oauth-mtls-lab
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"

test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
kubectl cluster-info
```

## 2. Create the namespace and Secrets

```bash
kubectl apply -f oauth-mtls/shared/00-platform/namespace.yaml
```

For a fresh lab only, follow `shared/02-security/README.md` and then run:

```bash
oauth-mtls/shared/02-security/scripts/publish-shared-secrets.sh
```

If the Secrets and Keycloak PVC already exist, do not regenerate credentials.
Resume by inspecting them:

```bash
kubectl -n "$LAB_NS" get secret \
  keycloak-https-tls idp-jvm-truststore oauth-client-truststore \
  keycloak-bootstrap oauth-kafka-cli oauth-wrong-audience
kubectl -n "$LAB_NS" get pvc
```

## 3. Apply the realm and Keycloak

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
```

Inspect all evidence before continuing:

```bash
kubectl -n "$LAB_NS" get pod,service,pvc -o wide
kubectl -n "$LAB_NS" logs keycloak-0 -c keycloak --tail=200
kubectl -n "$LAB_NS" get endpoints keycloak
```

Keycloak imports the realm only when it does not already exist in its database.
Editing the ConfigMap or bootstrap Secret later does not overwrite a persisted
realm, administrator password, or OAuth client secret.

## 4. Verify HTTPS and discovery

Keep this running in terminal 1:

```bash
kubectl -n "$LAB_NS" port-forward service/keycloak 8443:8443
```

In terminal 2:

```bash
export LAB_NS=oauth-mtls-lab
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"
export KEYCLOAK_HOST=keycloak.oauth-mtls-lab.svc.cluster.local
export OAUTH_ISSUER="https://$KEYCLOAK_HOST:8443/realms/cfk-oauth"

curl --fail --silent --show-error \
  --cacert "$PKI_ROOT/ca/ca.pem" \
  --resolve "$KEYCLOAK_HOST:8443:127.0.0.1" \
  "$OAUTH_ISSUER/.well-known/openid-configuration" |
jq '{issuer,token_endpoint,jwks_uri}'
```

The returned issuer must exactly equal `$OAUTH_ISSUER`. Continue with
[Keycloak token validation](KEYCLOAK-TOKEN-VALIDATION.md).

