# CFK operator: no watch-scope change

Approach B does **not** add `oauth-mtls-lab` to the CFK operator's
`namespaceList`.

Keycloak, its Services, and the OAuth test Pod are native Kubernetes objects;
CFK does not reconcile them. CFK only needs to keep watching the existing
`production-mtls` namespace, which is already present in
`production-mtls/01-operator/values.yaml`.

The preflight verifies that `production-mtls` remains in both the Helm values
and the live operator arguments. Do not run the Approach A Helm values for
this branch.
