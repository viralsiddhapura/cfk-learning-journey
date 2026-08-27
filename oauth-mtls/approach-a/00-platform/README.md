# Platform boundary

Approach A uses the shared namespace manifest:

```bash
kubectl apply -f oauth-mtls/shared/00-platform/namespace.yaml
```

The expected namespace is `oauth-mtls-lab`. Do not place generated
certificates or credentials in this directory.

Before applying anything, pin the intended Kubernetes context outside Git:

```bash
export LAB_NS=oauth-mtls-lab
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"
export EXPECTED_CONTEXT="$(kubectl config current-context)"

install -d -m 700 "$PKI_ROOT"
printf '%s\n' "$EXPECTED_CONTEXT" > "$PKI_ROOT/kube-context.id"
chmod 600 "$PKI_ROOT/kube-context.id"
```

Every mutating script checks this file before changing the cluster.
