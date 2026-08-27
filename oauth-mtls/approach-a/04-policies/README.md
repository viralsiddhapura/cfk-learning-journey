# Optional ingress policy

`network-policy.yaml` allows ingress from:

- Pods in `oauth-mtls-lab`;
- the CFK operator Pod in `cfk-system`.

It does not select egress, so DNS, Keycloak JWKS/token requests, and Kubernetes
control-plane access are not restricted by this file.

Do not apply it until Keycloak, KRaft, Kafka, and the OAuth client have all
passed their baseline tests:

```bash
kubectl apply --dry-run=server \
  -f oauth-mtls/approach-a/04-policies/network-policy.yaml

kubectl apply \
  -f oauth-mtls/approach-a/04-policies/network-policy.yaml
```

After applying it, repeat the complete positive and negative test matrix.
Kubelet probes and `kubectl port-forward` interact with NetworkPolicy in
CNI-specific ways. Remove this policy and inspect the CNI behavior if a path
that previously worked becomes unreachable:

```bash
kubectl -n oauth-mtls-lab delete networkpolicy \
  allow-oauth-mtls-lab-and-cfk-ingress
```
