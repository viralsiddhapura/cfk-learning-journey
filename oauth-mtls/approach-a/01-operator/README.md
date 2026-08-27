# Existing CFK operator scope

Approach A reuses the CFK operator installed in `cfk-system`; it must not
install a second operator.

`namespaceList` is a complete Helm value, not an append-only setting. A static
`values.yaml` in this approach could silently remove another watched namespace.
For that reason, this directory uses `scripts/manage-watch-scope.sh`. The
script reads the current Helm values, adds or removes only `oauth-mtls-lab`,
preserves every other entry, and prints each safety check.

Add the lab namespace after creating it:

```bash
oauth-mtls/approach-a/01-operator/scripts/manage-watch-scope.sh add
```

Inspect without changing anything:

```bash
oauth-mtls/approach-a/01-operator/scripts/manage-watch-scope.sh show
```

Remove the namespace from the watch list only after all Approach A CFK custom
resources have been deleted:

```bash
oauth-mtls/approach-a/01-operator/scripts/manage-watch-scope.sh remove
```

Defaults can be overridden with `LAB_NS`, `CFK_NS`, `CFK_RELEASE`,
`CFK_CHART_VERSION`, and `PKI_ROOT`, but the script deliberately accepts only
the fixed lab/operator namespaces documented by this repository.
