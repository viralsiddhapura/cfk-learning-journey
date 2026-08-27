# Shared OAuth and TLS security material

These scripts create the material shared by both approaches. They never store
generated private keys or credentials in this repository.

## Files created outside Git

The default root is:

```text
~/.cfk-pki/oauth-mtls-lab/
├── kube-context.id
├── ca/
├── releases/<generation>/
├── keycloak/
├── credentials/
├── cp-default-cacerts
└── idp-truststore.jks
```

- `ca/ca-key.pem` is the encrypted signing key and never enters Kubernetes.
- `keycloak/keycloak-key.pem` is Keycloak's HTTPS server private key.
- `idp-truststore.jks` contains the CP image's normal public roots plus the lab
  CA. Kafka and the OAuth test client use it to trust Keycloak HTTPS.
- `credentials/` contains bootstrap and OAuth client credentials with mode
  `0600`.

## Preparation order

Run from the repository root:

```bash
export LAB_NS=oauth-mtls-lab
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"
export EXPECTED_CONTEXT="$(kubectl config current-context)"
export GEN1="generation-1-$(date -u +%Y%m%dT%H%M%SZ)"

install -d -m 700 "$PKI_ROOT"
printf '%s\n' "$EXPECTED_CONTEXT" > "$PKI_ROOT/kube-context.id"
chmod 600 "$PKI_ROOT/kube-context.id"

oauth-mtls/shared/02-security/scripts/generate-cfk-pki.sh "$GEN1"
oauth-mtls/shared/02-security/scripts/generate-keycloak-leaf.sh
oauth-mtls/shared/02-security/scripts/build-idp-truststore.sh
printf '%s\n' "$GEN1" > "$PKI_ROOT/generation-1.id"
chmod 600 "$PKI_ROOT/generation-1.id"
```

If this lab was already initialized through `doc/oauth-mtls/README.md`, do not
regenerate it. Verify the existing files and continue with the deployment
branch. Keycloak realm import and bootstrap administration are one-time
operations against its PVC.

After applying `shared/00-platform/namespace.yaml`, a fresh installation may
publish the native Kubernetes Secrets with:

```bash
oauth-mtls/shared/02-security/scripts/publish-shared-secrets.sh
```

That script refuses to replace the three identity/bootstrap Secrets. This is
deliberate: changing their values does not update an already imported Keycloak
realm and can lock the learner out. Certificate rotation is a separate
procedure.

