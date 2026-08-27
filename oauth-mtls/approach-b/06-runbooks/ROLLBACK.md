# Roll back Approach B

Rollback removes only the OAuth listener overlay. Kafka data and the original
mTLS listeners remain. This is another controlled sequential broker roll.

The order matters: keep Keycloak and both overlay Secrets available until
Kafka no longer advertises port `9094` and the rollback health gate passes.

## 1. Re-establish context and paths

```bash
export LAB_NS=oauth-mtls-lab
export EXISTING_NS=production-mtls
export KAFKA_NAME=kafka
export CFK_NS=cfk-system
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"
export EXPECTED_CONTEXT="$(cat "$PKI_ROOT/kube-context.id")"
export STATE_DIR="$PKI_ROOT/approach-b"

export APPROACH_B_KAFKA=oauth-mtls/approach-b/03-components/kafka.yaml
export ORIGINAL_KAFKA=production-mtls/03-components/kafka.yaml

test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
test "$(cat "$PKI_ROOT/kube-context.id")" = "$EXPECTED_CONTEXT"
```

## 2. Stop new OAuth traffic and capture rollback evidence

```bash
kubectl -n "$LAB_NS" delete pod oauth-client \
  --ignore-not-found --wait=true --timeout=5m

kubectl -n "$EXISTING_NS" get pods -l app=kafka -o json |
  jq -r '.items | sort_by(.metadata.name)[] |
    [.metadata.name, .metadata.uid,
     .metadata.labels["controller-revision-hash"],
     ([.status.conditions[]? | select(.type == "Ready") | .status][0] // "False")] | @tsv' \
  > "$STATE_DIR/pods.before-rollback.tsv"

chmod 600 "$STATE_DIR/pods.before-rollback.tsv"
```

Prove the live object still matches the Approach B source before using another
full manifest:

```bash
set +e
kubectl diff -f "$APPROACH_B_KAFKA"
enabled_diff_rc=$?
set -e

echo "enabledManifestDiffExit=$enabled_diff_rc"
test "$enabled_diff_rc" -eq 0
```

If this returns `1`, the live Kafka object drifted after enablement. Stop and
explain that drift before rollback.

## 3. Review the removal diff

Verify that the original source file itself has not changed since preflight:

```bash
expected_base_hash=$(cut -f7 "$STATE_DIR/preflight.tsv")
current_base_hash=$(shasum -a 256 "$ORIGINAL_KAFKA" | awk '{print $1}')
test "$current_base_hash" = "$expected_base_hash"
```

Now server-validate and review it:

```bash
kubectl apply --dry-run=server -f "$ORIGINAL_KAFKA"

set +e
kubectl diff -f "$ORIGINAL_KAFKA"
rollback_diff_rc=$?
set -e

echo "rollbackDiffExit=$rollback_diff_rc"
test "$rollback_diff_rc" -eq 1
```

The diff may remove only:

- the `oauth:9094` custom listener;
- the `idp-jvm-truststore` volume and mount;
- the three truststore JVM arguments;
- the one JWKS allowlist JVM argument;
- corresponding CFK-generated StatefulSet/Service configuration.

Stop if any original mTLS, storage, replica, PVC, KRaft, or unrelated setting
changes.

## 4. Apply the original source and wait for every broker

```bash
apply_approach_b_rollback() {
  printf 'Type REMOVE-oauth-listener to start the rollback roll: '
  IFS= read -r confirmation
  test "$confirmation" = REMOVE-oauth-listener || {
    echo 'Aborted.' >&2
    return 1
  }

  kubectl apply -f "$ORIGINAL_KAFKA"
}

apply_approach_b_rollback

bash oauth-mtls/approach-b/02-security/scripts/wait-kafka-roll.sh rollback
```

The script proves that listener `9094` is gone, every broker was replaced,
Kafka and KRaft remain healthy through the original mTLS path, and every Kafka
PVC UID/PV remains identical to the pre-enable snapshot.

After this succeeds, `production-mtls/03-components/kafka.yaml` is again the
sole Kafka source of truth.

## 5. Remove only lab-owned overlay resources

Verify ownership before deletion:

```bash
for secret_name in tls-kafka-oauth idp-jvm-truststore
do
  owner=$(kubectl -n "$EXISTING_NS" get secret "$secret_name" \
    -o jsonpath='{.metadata.labels.app\.kubernetes\.io/managed-by}')
  test "$owner" = cfk-oauth-mtls-lab
done

policy_owner=$(kubectl -n "$EXISTING_NS" get networkpolicy \
  allow-oauth-lab-to-kafka \
  -o jsonpath='{.metadata.labels.app\.kubernetes\.io/managed-by}')
test "$policy_owner" = cfk-oauth-mtls-lab
```

Delete only after every test above succeeds:

```bash
remove_approach_b_resources() {
  printf 'Type REMOVE-oauth-overlay to delete the overlay resources: '
  IFS= read -r confirmation
  test "$confirmation" = REMOVE-oauth-overlay || {
    echo 'Aborted.' >&2
    return 1
  }

  kubectl -n "$EXISTING_NS" delete secret \
    tls-kafka-oauth idp-jvm-truststore

  kubectl -n "$EXISTING_NS" delete networkpolicy \
    allow-oauth-lab-to-kafka

  kubectl -n "$LAB_NS" delete configmap oauth-test-settings \
    --ignore-not-found
}

remove_approach_b_resources
```

## 6. Final checks and optional shared cleanup

```bash
kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -o json |
  jq -e '
    ((.spec.listeners.custom // []) | all(.name != "oauth" and .port != 9094)) and
    ([.spec.mountedVolumes.volumes[]? |
      select(.name == "idp-jvm-truststore")] | length == 0) and
    ([.spec.configOverrides.jvm[]? |
      select(contains("oauthbearer.allowed.urls="))] | length == 0)
  '

kubectl -n "$EXISTING_NS" get service kafka -o json |
  jq -e '.spec.ports | all(.port != 9094)'

kubectl -n "$EXISTING_NS" get pvc -l type=kafka \
  -o custom-columns='PVC:.metadata.name,UID:.metadata.uid,PV:.spec.volumeName,STATUS:.status.phase'
```

Delete shared Keycloak or `oauth-mtls-lab` only if no other approach or client
uses them. Namespace deletion removes Keycloak's learning database PVC
according to the live StorageClass reclaim policy. It does not delete the CA
private key below `$PKI_ROOT`; retain or destroy that material according to
your lab/audit decision, not as an automatic rollback step.
