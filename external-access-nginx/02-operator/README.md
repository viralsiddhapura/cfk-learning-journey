# Existing CFK operator watch scope

This lab reuses the CFK operator already installed as `confluent-operator` in
`cfk-system`; it does not install a second operator.

The operator is namespace-scoped. Its Helm `namespaceList` is a complete list,
not an append-only value, so a static values file could accidentally remove
namespaces used by other labs. `manage-watch-scope.sh` reads the installed
values and adds or removes only `kafka-nginx-lab`.

After creating the namespaces, add the lab namespace:

```bash
./02-operator/manage-watch-scope.sh add
```

Inspect the current state without changing it:

```bash
./02-operator/manage-watch-scope.sh show
```

Remove it only after the lab's CFK resources have been deleted:

```bash
./02-operator/manage-watch-scope.sh remove
```

The script pins the expected Docker Desktop context, operator namespace,
release name, and chart version. It uses `--reuse-values`, changes only
`namespaced` and `namespaceList`, requests rollback if the Helm upgrade fails,
and verifies the result.
