# Minimal OAuth + mTLS lab for CFK (without authorization)

> **Executable manifests:** the deployable source has been extracted into
> [`oauth-mtls/`](../../oauth-mtls/README.md). Use its `shared/`,
> `approach-a/`, and `approach-b/` numbered directories as the source of truth.
> The inline blocks below remain useful as an expanded explanation and command
> trace, but do not maintain a second hand-edited Kafka manifest from them.

This runbook adds OAuth authentication with Keycloak while keeping custom TLS
encryption on every application, data-plane, replication, and controller path
used by the lab. It deliberately does **not** enable Confluent RBAC, Kafka ACLs,
or other Kafka/Confluent application authorization. Kubernetes RBAC still
governs `kubectl`, CFK, and Secret access.

The two deployment approaches in this document are alternatives:

- **Approach A — clean learning environment:** deploy one Keycloak, one KRaft
  controller, one Kafka broker, and one test client in a new
  `oauth-mtls-lab` namespace.
- **Approach B — lowest additional resource usage:** deploy only Keycloak and
  the test client in `oauth-mtls-lab`, then add a new OAuth custom listener to
  a different, already healthy Kafka cluster. Existing internal, replication,
  and controller listeners remain unchanged on mTLS.

Do not execute both approaches against the same Kafka cluster. Complete the
decision and the common Keycloak preparation, then follow exactly one branch.

> **Learning-only topology:** Approach A intentionally uses one Kafka broker,
> one KRaft controller, Keycloak's embedded development database, and one
> Keycloak replica. It is small enough for Docker Desktop, but it is not a
> supported production or high-availability design. A production design needs
> at least three brokers, three controllers, highly available Keycloak with an
> external database, backups, authorization, monitoring, and managed secrets.

## 1. What this lab proves

The successful end-to-end flow is:

```text
OAuth test client
  |
  | 1. HTTPS + clientId/clientSecret
  v
Keycloak token endpoint
  |
  | 2. signed access-token JWT
  v
OAuth test client
  |
  | 3. SASL_SSL + OAUTHBEARER JWT
  v
Kafka custom listener :9094
  |
  | 4. HTTPS JWKS lookup/refresh
  v
Keycloak JWKS endpoint
```

Meanwhile, the clean lab keeps its control plane independent from OAuth:

```text
Kafka <----- custom TLS + mandatory mTLS -----> KRaft
Kafka <----- custom TLS + mandatory mTLS -----> Kafka replication listener
```

The security layers are independent:

| Layer | What it proves |
|---|---|
| Custom TLS | The server owns the expected private key, the hostname is in the certificate SANs, and traffic is encrypted in transit. |
| OAuth | The caller obtained a signed JWT from the configured issuer for the expected audience. |
| Authorization | What the authenticated identity may do. This layer is intentionally absent from this lab. |

Without ACLs or RBAC, OAuth establishes the principal but does not provide
permission isolation. A successful OAuth identity can perform operations that
the otherwise unprotected Kafka authorization configuration permits.

The phrase **full TLS** in this runbook covers the traffic exercised here:
Keycloak HTTPS, Kafka client traffic, Kafka-to-KRaft traffic, inter-broker
traffic, and Kafka's embedded REST endpoint. It does not claim that every
optional operational endpoint, such as JMX or every monitoring integration,
has been secured or exposed.

## 2. Ordinary OAuth versus passwordless OAuth

This repository currently uses Confluent Platform `7.9.8` and CFK `3.3.0`.
That version choice determines the implementation.

| Method | Client authenticates to Keycloak with | Human password involved? | Supported by current CP 7.9.8 lab? | Use here? |
|---|---|---:|---:|---:|
| OAuth client credentials | `clientId` and `clientSecret` | No | Yes | **Yes** |
| Confluent passwordless OAuth/client assertion | A signed private-key JWT assertion | No | Starts with CP 8.0 | No |

OAuth client credentials is non-interactive machine authentication, but it is
not Confluent's feature named **passwordless OAuth**. The client secret still
exists and must be protected and rotated.

In both approaches in this runbook:

| Role | Authentication used |
|---|---|
| KRaft controller listener, server side | mTLS |
| Kafka connecting to KRaft, client side | mTLS |
| Kafka internal and replication listeners | mTLS |
| Kafka custom listener `oauth:9094`, server side | OAuth JWT validation over TLS |
| Test client connecting to Kafka | OAuth client credentials over TLS |

Kafka is the OAuth **resource server**. Keycloak is the OAuth authorization
server/identity provider. The test Pod is the OAuth **client**. Kafka does not
need a Keycloak client secret merely to validate tokens on this custom
listener; it uses Keycloak's public JWKS. The test client needs a client ID and
secret because it requests tokens.

Do not convert KRaft or replication to OAuth for this first lab. Doing so makes
quorum formation and broker startup depend on Keycloak token availability and
requires separate OAuth client identities for controller and broker traffic.

## 3. Decision tree

```text
Start
 |
 |-- Is CP lower than 8.0? -- yes --> use clientId/clientSecret OAuth
 |                               (this is the current CP 7.9.8 decision)
 |
 |-- Do you have a healthy, CFK-managed Kafka cluster that:
 |     * was created with user-provided TLS,
 |     * has valid certificates,
 |     * has no existing listener named oauth,
 |     * can accept a listener-specific TLS Secret, and
 |     * can tolerate one controlled Kafka roll?
 |          |
 |          |-- no/uncertain --> Approach A: clean oauth-mtls-lab cluster
 |          |
 |          `-- yes ---------> Approach B: add custom listener :9094
 |
 `-- Never change the authentication type of an existing listener.
     Add a new listener or build a new cluster.
```

Always run the discovery and health gate. Do not assume that a namespace from a
previous exercise still contains a healthy Kafka cluster.

## 4. Prerequisites and common variables

Run commands from the Git repository root, `cfk-learning-journey/`.

Required local tools:

```bash
kubectl version --client
helm version
docker version
openssl version
keytool -help >/dev/null
jq --version
python3 --version
```

The existing certificate scripts require OpenSSL 3 or newer. On macOS, the
Apple LibreSSL binary is not sufficient; put Homebrew OpenSSL 3 earlier in
`PATH`.

Set and record the target cluster before making changes:

```bash
export LAB_NS=oauth-mtls-lab
export CFK_NS=cfk-system
export CFK_RELEASE=confluent-operator
export CFK_CHART_VERSION=0.1718.10
export CP_IMAGE=docker.io/confluentinc/cp-server:7.9.8

export EXPECTED_CONTEXT="$(kubectl config current-context)"
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"

export KEYCLOAK_HOST="keycloak.$LAB_NS.svc.cluster.local"
export KEYCLOAK_BASE_URL="https://$KEYCLOAK_HOST:8443"
export KEYCLOAK_REALM=cfk-oauth
export OAUTH_ISSUER="$KEYCLOAK_BASE_URL/realms/$KEYCLOAK_REALM"
export OAUTH_TOKEN_ENDPOINT="$OAUTH_ISSUER/protocol/openid-connect/token"
export OAUTH_JWKS_ENDPOINT="$OAUTH_ISSUER/protocol/openid-connect/certs"
export OAUTH_AUDIENCE=kafka

# The inline manifests intentionally use these fixed names and versions.
test "$LAB_NS" = oauth-mtls-lab
test "$CFK_NS" = cfk-system
test "$OAUTH_AUDIENCE" = kafka
test "$CP_IMAGE" = docker.io/confluentinc/cp-server:7.9.8

printf 'context=%s namespace=%s issuer=%s\n' \
  "$EXPECTED_CONTEXT" "$LAB_NS" "$OAUTH_ISSUER"
kubectl cluster-info
kubectl get nodes -o wide
kubectl get storageclass standard \
  -o custom-columns='NAME:.metadata.name,PROVISIONER:.provisioner,RECLAIM:.reclaimPolicy,BINDING:.volumeBindingMode'
```

Stop if the context or cluster is not the intended lab cluster.

Run section 4 again in every new terminal so that an empty shell variable does
not silently target the wrong namespace or endpoint.

Persist the context outside Git:

```bash
install -d -m 700 "$PKI_ROOT"
printf '%s\n' "$EXPECTED_CONTEXT" > "$PKI_ROOT/kube-context.id"
chmod 600 "$PKI_ROOT/kube-context.id"
test "$(kubectl config current-context)" = \
  "$(cat "$PKI_ROOT/kube-context.id")"
```

Inspect capacity. Metrics Server may not be installed on Docker Desktop:

```bash
kubectl top nodes || true
kubectl get nodes \
  -o custom-columns='NAME:.metadata.name,CPU:.status.allocatable.cpu,MEMORY:.status.allocatable.memory,EPHEMERAL:.status.allocatable.ephemeral-storage'
kubectl get pods -A -o wide
```

## 5. Create the shared namespace

Both approaches use `oauth-mtls-lab` for Keycloak and the test client:

```bash
test "$(kubectl config current-context)" = "$EXPECTED_CONTEXT"
kubectl create namespace "$LAB_NS"
kubectl get namespace "$LAB_NS"
```

If it already exists, stop and determine whether this is an intentional resume.
Do not regenerate client secrets over an existing Keycloak database.

## 6. Generate custom certificates outside Git

The existing audited mTLS generator is reused to create a lab CA plus Kafka
and KRaft certificates. It also generates unused certificates for later CP
components; only the required identities are published in this runbook.

Use 30-day lab leaves rather than the earlier two-day rotation exercise:

```bash
export LEAF_DAYS=30
export CA_DAYS=365
export EXPECTED_LEAF_DAYS=30
export GEN1="generation-1-$(date -u +%Y%m%dT%H%M%SZ)"

MTLS_NAMESPACE="$LAB_NS" \
PKI_ROOT="$PKI_ROOT" \
LEAF_DAYS="$LEAF_DAYS" \
CA_DAYS="$CA_DAYS" \
  production-mtls/02-security/scripts/generate-pki.sh "$GEN1"

MTLS_NAMESPACE="$LAB_NS" \
PKI_ROOT="$PKI_ROOT" \
EXPECTED_LEAF_DAYS="$EXPECTED_LEAF_DAYS" \
  production-mtls/02-security/scripts/inspect-generation.sh "$GEN1"

printf '%s\n' "$GEN1" > "$PKI_ROOT/generation-1.id"
chmod 600 "$PKI_ROOT/generation-1.id"
```

The CA private key remains encrypted at:

```text
~/.cfk-pki/oauth-mtls-lab/ca/ca-key.pem
```

Never copy the CA private key or its passphrase into Kubernetes or Git.

### 6.1 Issue the Keycloak HTTPS leaf

Keycloak gets a distinct server key. Its certificate is signed by the same lab
CA so that the trust model remains easy to inspect.

```bash
export KEYCLOAK_PKI="$PKI_ROOT/keycloak"
install -d -m 700 "$KEYCLOAK_PKI"

cat > "$KEYCLOAK_PKI/openssl.cnf" <<'EOF'
[req]
prompt = no
distinguished_name = dn
req_extensions = req_ext

[dn]
CN = keycloak.oauth-mtls-lab.svc.cluster.local
O = CFK Learning Lab

[req_ext]
subjectAltName = @alt_names

[leaf_ext]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid,issuer
subjectAltName = @alt_names

[alt_names]
DNS.1 = keycloak
DNS.2 = keycloak.oauth-mtls-lab
DNS.3 = keycloak.oauth-mtls-lab.svc
DNS.4 = keycloak.oauth-mtls-lab.svc.cluster.local
DNS.5 = localhost
IP.1 = 127.0.0.1
EOF

openssl genpkey \
  -algorithm RSA \
  -pkeyopt rsa_keygen_bits:3072 \
  -out "$KEYCLOAK_PKI/keycloak-key.pem"

openssl req \
  -new \
  -sha256 \
  -key "$KEYCLOAK_PKI/keycloak-key.pem" \
  -config "$KEYCLOAK_PKI/openssl.cnf" \
  -out "$KEYCLOAK_PKI/keycloak.csr.pem"

openssl x509 \
  -req \
  -sha256 \
  -days "$LEAF_DAYS" \
  -in "$KEYCLOAK_PKI/keycloak.csr.pem" \
  -CA "$PKI_ROOT/ca/ca.pem" \
  -CAkey "$PKI_ROOT/ca/ca-key.pem" \
  -passin "file:$PKI_ROOT/ca/ca-passphrase" \
  -CAserial "$PKI_ROOT/ca/ca.srl" \
  -extfile "$KEYCLOAK_PKI/openssl.cnf" \
  -extensions leaf_ext \
  -out "$KEYCLOAK_PKI/keycloak.crt"

chmod 600 "$KEYCLOAK_PKI/keycloak-key.pem"
chmod 644 "$KEYCLOAK_PKI/keycloak.crt"

openssl verify \
  -CAfile "$PKI_ROOT/ca/ca.pem" \
  -purpose sslserver \
  "$KEYCLOAK_PKI/keycloak.crt"

openssl x509 \
  -in "$KEYCLOAK_PKI/keycloak.crt" \
  -checkhost "$KEYCLOAK_HOST" \
  -noout

openssl x509 \
  -in "$KEYCLOAK_PKI/keycloak.crt" \
  -noout -subject -issuer -serial -dates -ext subjectAltName
```

### 6.2 Build the Java truststore used for Keycloak HTTPS

Kafka's OAuth validator and the Java test client must trust the private CA
that signed Keycloak. This JVM truststore is distinct from Kafka's own server
certificate.

The password protects truststore integrity; it does not protect a private key
because this truststore contains only public CA certificates. Start from the
exact CP image's normal Java CA store, convert it to JKS, and then add the lab
CA. This preserves the image's standard public roots instead of replacing them
with a lab-only truststore.

```bash
export TRUSTSTORE_PASSWORD=changeit
export CP_DEFAULT_CACERTS="$PKI_ROOT/cp-default-cacerts"

docker image inspect "$CP_IMAGE" >/dev/null || docker pull "$CP_IMAGE"

CP_JAVA_HOME=$(docker run --rm \
  --entrypoint /bin/sh \
  "$CP_IMAGE" \
  -ec 'dirname "$(dirname "$(readlink -f "$(command -v java)")")"')

(
  set -e
  container_id=$(docker create "$CP_IMAGE")
  trap 'docker rm -f "$container_id" >/dev/null 2>&1 || true' EXIT

  docker cp -L \
    "$container_id:$CP_JAVA_HOME/lib/security/cacerts" \
    "$CP_DEFAULT_CACERTS"
)

keytool -list \
  -keystore "$CP_DEFAULT_CACERTS" \
  -storepass "$TRUSTSTORE_PASSWORD" >/dev/null

keytool -importkeystore \
  -noprompt \
  -srckeystore "$CP_DEFAULT_CACERTS" \
  -srcstorepass "$TRUSTSTORE_PASSWORD" \
  -destkeystore "$PKI_ROOT/idp-truststore.jks" \
  -deststoretype JKS \
  -deststorepass "$TRUSTSTORE_PASSWORD"

keytool -importcert \
  -noprompt \
  -alias oauth-mtls-lab-ca \
  -file "$PKI_ROOT/ca/ca.pem" \
  -keystore "$PKI_ROOT/idp-truststore.jks" \
  -storepass "$TRUSTSTORE_PASSWORD"

keytool -list \
  -keystore "$PKI_ROOT/idp-truststore.jks" \
  -storepass "$TRUSTSTORE_PASSWORD"
```

### 6.3 Publish common Keycloak and trust material

```bash
kubectl -n "$LAB_NS" create secret tls keycloak-https-tls \
  --cert="$KEYCLOAK_PKI/keycloak.crt" \
  --key="$KEYCLOAK_PKI/keycloak-key.pem"

kubectl -n "$LAB_NS" create secret generic idp-jvm-truststore \
  --from-file=truststore.jks="$PKI_ROOT/idp-truststore.jks" \
  --from-file=ca.pem="$PKI_ROOT/ca/ca.pem"

kubectl -n "$LAB_NS" get secret \
  keycloak-https-tls idp-jvm-truststore
```

## 7. Create the Keycloak credentials and realm

Generate the bootstrap administrator password and two OAuth workload secrets.
`kafka-cli` is the positive client. `kafka-wrong-audience` exists only to prove
that Kafka rejects a validly signed token intended for another resource.

```bash
export KEYCLOAK_ADMIN_PASSWORD="$(openssl rand -hex 24)"
export KAFKA_CLI_CLIENT_SECRET="$(openssl rand -hex 32)"
export WRONG_AUD_CLIENT_SECRET="$(openssl rand -hex 32)"

kubectl -n "$LAB_NS" create secret generic keycloak-bootstrap \
  --from-literal=username=keycloak-admin \
  --from-literal=password="$KEYCLOAK_ADMIN_PASSWORD"

kubectl -n "$LAB_NS" create secret generic oauth-kafka-cli \
  --from-literal=clientId=kafka-cli \
  --from-literal=clientSecret="$KAFKA_CLI_CLIENT_SECRET"

kubectl -n "$LAB_NS" create secret generic oauth-wrong-audience \
  --from-literal=clientId=kafka-wrong-audience \
  --from-literal=clientSecret="$WRONG_AUD_CLIENT_SECRET"

unset KEYCLOAK_ADMIN_PASSWORD
unset KAFKA_CLI_CLIENT_SECRET
unset WRONG_AUD_CLIENT_SECRET
```

Kubernetes Secrets are base64-encoded by default, not automatically encrypted
at rest. A production cluster also needs etcd encryption, restrictive
Kubernetes RBAC, and preferably an external secret manager.

Create a deterministic realm import. The ConfigMap contains a placeholder,
not the real client secret; Keycloak resolves it from the Pod environment on
the first import.

```bash
kubectl apply -f - <<'YAML'
apiVersion: v1
kind: ConfigMap
metadata:
  name: keycloak-realm-import
  namespace: oauth-mtls-lab
data:
  cfk-oauth-realm.json: |
    {
      "realm": "cfk-oauth",
      "displayName": "CFK OAuth Learning Lab",
      "enabled": true,
      "sslRequired": "all",
      "registrationAllowed": false,
      "resetPasswordAllowed": false,
      "rememberMe": false,
      "defaultSignatureAlgorithm": "RS256",
      "accessTokenLifespan": 300,
      "clients": [
        {
          "clientId": "kafka",
          "name": "Kafka resource-server audience",
          "enabled": true,
          "protocol": "openid-connect",
          "bearerOnly": true
        },
        {
          "clientId": "kafka-cli",
          "name": "Kafka CLI test client",
          "enabled": true,
          "protocol": "openid-connect",
          "clientAuthenticatorType": "client-secret",
          "secret": "${KAFKA_CLI_CLIENT_SECRET}",
          "publicClient": false,
          "serviceAccountsEnabled": true,
          "standardFlowEnabled": false,
          "directAccessGrantsEnabled": false,
          "implicitFlowEnabled": false,
          "fullScopeAllowed": false,
          "protocolMappers": [
            {
              "name": "kafka-audience",
              "protocol": "openid-connect",
              "protocolMapper": "oidc-audience-mapper",
              "consentRequired": false,
              "config": {
                "included.client.audience": "kafka",
                "id.token.claim": "false",
                "access.token.claim": "true",
                "introspection.token.claim": "true"
              }
            },
            {
              "name": "oauth-lab-group",
              "protocol": "openid-connect",
              "protocolMapper": "oidc-hardcoded-claim-mapper",
              "consentRequired": false,
              "config": {
                "claim.name": "groups",
                "claim.value": "[\"oauth-lab\"]",
                "jsonType.label": "JSON",
                "id.token.claim": "false",
                "access.token.claim": "true",
                "introspection.token.claim": "true"
              }
            }
          ]
        },
        {
          "clientId": "kafka-wrong-audience",
          "name": "Negative-test client with a non-Kafka audience",
          "enabled": true,
          "protocol": "openid-connect",
          "clientAuthenticatorType": "client-secret",
          "secret": "${WRONG_AUD_CLIENT_SECRET}",
          "publicClient": false,
          "serviceAccountsEnabled": true,
          "standardFlowEnabled": false,
          "directAccessGrantsEnabled": false,
          "implicitFlowEnabled": false,
          "fullScopeAllowed": false,
          "protocolMappers": [
            {
              "name": "non-kafka-audience",
              "protocol": "openid-connect",
              "protocolMapper": "oidc-audience-mapper",
              "consentRequired": false,
              "config": {
                "included.client.audience": "not-kafka",
                "id.token.claim": "false",
                "access.token.claim": "true",
                "introspection.token.claim": "true"
              }
            }
          ]
        }
      ]
    }
YAML
```

Conceptually, this creates:

- realm `cfk-oauth`: the isolated security domain;
- bearer-only client `kafka`: the resource-server audience;
- confidential client `kafka-cli`: the machine identity requesting tokens;
- audience mapper: inserts `aud: kafka` into its access tokens;
- group mapper: inserts a simple `groups` array for inspection only.
- confidential client `kafka-wrong-audience`: emits `aud: not-kafka` for the
  controlled Kafka resource-server negative test.

No Keycloak role is converted into a Kafka permission because authorization is
outside this lab.

## 8. Deploy one HTTPS Keycloak

The StatefulSet uses Keycloak's embedded `dev-file` database on a PVC. This is
convenient for learning and preserves the realm across Pod recreation, but it
is not a production database or HA deployment.

```bash
kubectl apply -f - <<'YAML'
apiVersion: v1
kind: ServiceAccount
metadata:
  name: keycloak
  namespace: oauth-mtls-lab
automountServiceAccountToken: false
---
apiVersion: v1
kind: Service
metadata:
  name: keycloak
  namespace: oauth-mtls-lab
spec:
  type: ClusterIP
  selector:
    app: keycloak
  ports:
    - name: https
      port: 8443
      targetPort: https
---
apiVersion: v1
kind: Service
metadata:
  name: keycloak-headless
  namespace: oauth-mtls-lab
spec:
  clusterIP: None
  selector:
    app: keycloak
  ports:
    - name: https
      port: 8443
      targetPort: https
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: keycloak
  namespace: oauth-mtls-lab
spec:
  serviceName: keycloak-headless
  replicas: 1
  selector:
    matchLabels:
      app: keycloak
  template:
    metadata:
      labels:
        app: keycloak
    spec:
      serviceAccountName: keycloak
      automountServiceAccountToken: false
      securityContext:
        fsGroup: 1000
        fsGroupChangePolicy: OnRootMismatch
      containers:
        - name: keycloak
          image: quay.io/keycloak/keycloak:26.7.2
          imagePullPolicy: IfNotPresent
          args:
            - start
            - --import-realm
          env:
            - name: KC_HOSTNAME
              value: https://keycloak.oauth-mtls-lab.svc.cluster.local:8443
            - name: KC_HOSTNAME_STRICT
              value: "true"
            - name: KC_HTTP_ENABLED
              value: "false"
            - name: KC_HTTPS_PORT
              value: "8443"
            - name: KC_HTTPS_CERTIFICATE_FILE
              value: /mnt/keycloak-tls/tls.crt
            - name: KC_HTTPS_CERTIFICATE_KEY_FILE
              value: /mnt/keycloak-tls/tls.key
            - name: KC_HTTPS_CERTIFICATES_RELOAD_PERIOD
              value: 1m
            - name: KC_HEALTH_ENABLED
              value: "true"
            - name: KC_METRICS_ENABLED
              value: "true"
            - name: KC_DB
              value: dev-file
            - name: KC_CACHE
              value: local
            - name: KC_BOOTSTRAP_ADMIN_USERNAME
              valueFrom:
                secretKeyRef:
                  name: keycloak-bootstrap
                  key: username
            - name: KC_BOOTSTRAP_ADMIN_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: keycloak-bootstrap
                  key: password
            - name: KAFKA_CLI_CLIENT_SECRET
              valueFrom:
                secretKeyRef:
                  name: oauth-kafka-cli
                  key: clientSecret
            - name: WRONG_AUD_CLIENT_SECRET
              valueFrom:
                secretKeyRef:
                  name: oauth-wrong-audience
                  key: clientSecret
          ports:
            - name: https
              containerPort: 8443
            - name: management
              containerPort: 9000
          startupProbe:
            httpGet:
              scheme: HTTPS
              path: /health/started
              port: management
            periodSeconds: 2
            failureThreshold: 120
            timeoutSeconds: 5
          readinessProbe:
            httpGet:
              scheme: HTTPS
              path: /health/ready
              port: management
            periodSeconds: 10
            failureThreshold: 6
            timeoutSeconds: 5
          livenessProbe:
            httpGet:
              scheme: HTTPS
              path: /health/live
              port: management
            periodSeconds: 10
            failureThreshold: 6
            timeoutSeconds: 5
          resources:
            requests:
              cpu: 250m
              memory: 768Mi
            limits:
              cpu: "1"
              memory: 2Gi
          securityContext:
            runAsNonRoot: true
            runAsUser: 1000
            runAsGroup: 1000
            allowPrivilegeEscalation: false
            capabilities:
              drop:
                - ALL
          volumeMounts:
            - name: keycloak-data
              mountPath: /opt/keycloak/data
            - name: keycloak-realm-import
              mountPath: /opt/keycloak/data/import
              readOnly: true
            - name: keycloak-https-tls
              mountPath: /mnt/keycloak-tls
              readOnly: true
      volumes:
        - name: keycloak-realm-import
          configMap:
            name: keycloak-realm-import
        - name: keycloak-https-tls
          secret:
            secretName: keycloak-https-tls
            defaultMode: 0440
  volumeClaimTemplates:
    - metadata:
        name: keycloak-data
      spec:
        storageClassName: standard
        accessModes:
          - ReadWriteOnce
        resources:
          requests:
            storage: 2Gi
YAML
```

Observe startup:

```bash
kubectl -n "$LAB_NS" rollout status \
  statefulset/keycloak \
  --timeout=10m

kubectl -n "$LAB_NS" get pod,service,pvc
kubectl -n "$LAB_NS" logs keycloak-0 -c keycloak --tail=200
```

Keycloak's startup import is one-time. If `cfk-oauth` already exists, changing
the ConfigMap and restarting Keycloak will not overwrite the realm or its
stored client secret. Bootstrap administrator creation is also one-time against
an empty database; changing `keycloak-bootstrap` later does not change the
existing administrator password. Use the Admin API/UI for later changes, or
explicitly rebuild this disposable Keycloak database.

Kubernetes HTTPS probes check endpoint health but do not validate the server
certificate chain or hostname. Section 9's `curl --cacert --resolve` command is
the TLS identity validation.

## 9. Validate Keycloak before deploying Kafka

Start a port-forward in one terminal:

```bash
kubectl -n "$LAB_NS" port-forward service/keycloak 8443:8443
```

In a second terminal, re-export the common variables and inspect discovery:

```bash
export LAB_NS=oauth-mtls-lab
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"
export KEYCLOAK_HOST="keycloak.$LAB_NS.svc.cluster.local"
export KEYCLOAK_BASE_URL="https://$KEYCLOAK_HOST:8443"
export OAUTH_ISSUER="$KEYCLOAK_BASE_URL/realms/cfk-oauth"
export OAUTH_TOKEN_ENDPOINT="$OAUTH_ISSUER/protocol/openid-connect/token"
export OAUTH_JWKS_ENDPOINT="$OAUTH_ISSUER/protocol/openid-connect/certs"

curl \
  --fail \
  --silent \
  --show-error \
  --cacert "$PKI_ROOT/ca/ca.pem" \
  --resolve "$KEYCLOAK_HOST:8443:127.0.0.1" \
  "$OAUTH_ISSUER/.well-known/openid-configuration" |
jq '{issuer,token_endpoint,jwks_uri}'
```

The returned `issuer`, `token_endpoint`, and `jwks_uri` must exactly match the
values exported above, including `https`, port `8443`, realm name, and case.

Inspect Keycloak's public JWT signing keys:

```bash
curl \
  --fail \
  --silent \
  --show-error \
  --cacert "$PKI_ROOT/ca/ca.pem" \
  --resolve "$KEYCLOAK_HOST:8443:127.0.0.1" \
  "$OAUTH_JWKS_ENDPOINT" |
jq '.keys[] | {kid,kty,alg,use}'
```

The JWKS signing keys are not Keycloak's HTTPS key and are not TLS CAs.

Request a token without printing the secret or access token:

```bash
KAFKA_CLI_CLIENT_SECRET=$(
  kubectl -n "$LAB_NS" get secret oauth-kafka-cli \
    -o go-template='{{index .data "clientSecret" | base64decode}}'
)

TOKEN_RESPONSE=$(
  printf \
    'user = "kafka-cli:%s"\ndata = "grant_type=client_credentials"\n' \
    "$KAFKA_CLI_CLIENT_SECRET" |
  curl \
    --fail-with-body \
    --silent \
    --show-error \
    --cacert "$PKI_ROOT/ca/ca.pem" \
    --resolve "$KEYCLOAK_HOST:8443:127.0.0.1" \
    --header 'Content-Type: application/x-www-form-urlencoded' \
    --config - \
    "$OAUTH_TOKEN_ENDPOINT"
)

unset KAFKA_CLI_CLIENT_SECRET

printf '%s' "$TOKEN_RESPONSE" |
jq '{token_type,expires_in,scope}'
```

Inspect selected JWT claims. Decoding is inspection only; it does not verify
the JWT signature:

```bash
ACCESS_TOKEN="$(printf '%s' "$TOKEN_RESPONSE" | jq -r '.access_token')"

ACCESS_TOKEN="$ACCESS_TOKEN" python3 -c '
import base64
import json
import os

payload = os.environ["ACCESS_TOKEN"].split(".")[1]
payload += "=" * (-len(payload) % 4)
claims = json.loads(base64.urlsafe_b64decode(payload))
wanted = ("iss", "aud", "sub", "client_id", "azp", "groups", "iat", "exp")
print(json.dumps({key: claims.get(key) for key in wanted}, indent=2))
'

unset ACCESS_TOKEN
unset TOKEN_RESPONSE
```

Expected claims:

- `iss` exactly equals `$OAUTH_ISSUER`;
- `aud` contains `kafka`;
- `client_id` or `azp` identifies `kafka-cli`;
- `groups` contains `oauth-lab`;
- `exp` is approximately five minutes after `iat`.

Negative token test:

```bash
HTTP_STATUS=$(
  curl \
    --silent \
    --show-error \
    --output /tmp/keycloak-invalid-client.json \
    --write-out '%{http_code}' \
    --cacert "$PKI_ROOT/ca/ca.pem" \
    --resolve "$KEYCLOAK_HOST:8443:127.0.0.1" \
    --user 'kafka-cli:definitely-wrong' \
    --data 'grant_type=client_credentials' \
    "$OAUTH_TOKEN_ENDPOINT"
)

echo "HTTP status: $HTTP_STATUS"
jq . /tmp/keycloak-invalid-client.json
rm -f /tmp/keycloak-invalid-client.json
test "$HTTP_STATUS" = 401
```

Expected: HTTP `401` and `invalid_client`.

### Optional Keycloak Admin Console tour

Keep the port-forward running. Start a separate Chrome process that resolves
the internal issuer name to the port-forward:

```bash
open -na "Google Chrome" --args \
  --host-resolver-rules="MAP $KEYCLOAK_HOST 127.0.0.1" \
  "$KEYCLOAK_BASE_URL/admin/"
```

Retrieve the bootstrap username:

```bash
kubectl -n "$LAB_NS" get secret keycloak-bootstrap \
  -o go-template='{{index .data "username" | base64decode}}{{"\n"}}'
```

Copy the password to the macOS clipboard without displaying it:

```bash
kubectl -n "$LAB_NS" get secret keycloak-bootstrap \
  -o go-template='{{index .data "password" | base64decode}}' |
pbcopy
```

In the UI, inspect:

1. Realm selector: `cfk-oauth`.
2. Clients: `kafka` is the bearer-only resource server.
3. Client `kafka-cli`: client authentication and service accounts are enabled.
4. Client `kafka-wrong-audience`: its mapper emits `not-kafka`.
5. Client scopes/mappers: `kafka-audience` and `oauth-lab-group`.
6. Realm settings: access token lifetime is five minutes.

A browser warning is expected until the lab CA is trusted by macOS. Do not use
`curl -k` as a substitute for the authoritative `--cacert` validation.

## 10. Approach A: clean one-controller/one-broker lab

Choose this branch when there is no healthy existing Kafka cluster, when the
existing listener/certificate history is uncertain, or when isolation is more
important than resource use.

### 10.1 Extend the existing operator's watch scope

There is already one two-replica CFK operator in `cfk-system`. Do not install a
second operator. Its `namespaceList` is a complete value, so derive a new list
from the live release and append the lab namespace without dropping anything.

First capture the current release and values outside Git:

```bash
helm repo add confluentinc https://packages.confluent.io/helm
helm repo update confluentinc

helm list -n "$CFK_NS"
helm get values "$CFK_RELEASE" -n "$CFK_NS" -o yaml |
  tee "$PKI_ROOT/operator-values.before.yaml"

kubectl -n "$CFK_NS" get deployment confluent-operator \
  -o jsonpath='{.spec.replicas}{" replicas; args="}{.spec.template.spec.containers[0].args}{"\n"}'

INSTALLED_CHART=$(helm list -n "$CFK_NS" -o json |
  jq -r --arg release "$CFK_RELEASE" \
    '.[] | select(.name == $release) | .chart')

test "$INSTALLED_CHART" = \
  "confluent-for-kubernetes-$CFK_CHART_VERSION"

test "$(kubectl -n "$CFK_NS" get deployment confluent-operator \
  -o jsonpath='{.spec.replicas}')" = 2
```

Stop if the installed chart is not the pinned version. Widening watch scope is
not permission to upgrade or downgrade CFK.

Build the new complete list from the current values:

```bash
extend_operator_scope() {
  test "$LAB_NS" = oauth-mtls-lab || return 1
  test "$CFK_NS" = cfk-system || return 1
  test -s "$PKI_ROOT/kube-context.id" || return 1
  test "$(kubectl config current-context)" = \
    "$(cat "$PKI_ROOT/kube-context.id")" || return 1

  installed_chart=$(helm list -n "$CFK_NS" -o json |
    jq -r --arg release "$CFK_RELEASE" \
      '.[] | select(.name == $release) | .chart') || return 1
  test "$installed_chart" = \
    "confluent-for-kubernetes-$CFK_CHART_VERSION" || return 1

  current_namespace_list=$(helm get values "$CFK_RELEASE" \
    -n "$CFK_NS" -o json |
    jq -c '.namespaceList // []') || return 1

  updated_namespace_list=$(jq -cn \
    --argjson current "$current_namespace_list" \
    --arg lab "$LAB_NS" \
    '$current + [$lab] | unique') || return 1

  printf 'before=%s\nafter=%s\n' \
    "$current_namespace_list" "$updated_namespace_list"

  helm upgrade "$CFK_RELEASE" confluentinc/confluent-for-kubernetes \
    --namespace "$CFK_NS" \
    --version "$CFK_CHART_VERSION" \
    --reuse-values \
    --set namespaced=true \
    --set-json "namespaceList=$updated_namespace_list" \
    --atomic \
    --wait \
    --timeout 10m || return 1

  kubectl -n "$CFK_NS" rollout status \
    deployment/confluent-operator \
    --timeout=10m || return 1

  helm get values "$CFK_RELEASE" -n "$CFK_NS" -o json |
    jq -e --arg lab "$LAB_NS" \
      '(.namespaceList // []) | index($lab) != null'
}

extend_operator_scope
```

Expected: the arguments contain every original namespace plus
`oauth-mtls-lab`, and both operator replicas are Ready. Updating the watch list
does not deploy Kafka by itself.

### 10.2 Publish the KRaft and Kafka PEM Secrets

Only publish the two identities used by this minimal cluster:

```bash
export GEN1="$(cat "$PKI_ROOT/generation-1.id")"

for component in kraftcontroller kafka
do
  MTLS_NAMESPACE="$LAB_NS" \
  PKI_ROOT="$PKI_ROOT" \
  EXPECTED_CONTEXT="$EXPECTED_CONTEXT" \
  EXPECTED_LEAF_DAYS=30 \
    production-mtls/02-security/scripts/publish-secret.sh \
      "$GEN1" "$component"
done

kubectl -n "$LAB_NS" get secret \
  tls-kraftcontroller tls-kafka idp-jvm-truststore
```

Each component Secret contains `fullchain.pem`, `privkey.pem`, and
`cacerts.pem`. The private key belongs only to that component. The lab reuses
Kafka's server identity on its internal, replication, REST, and OAuth listener;
a production design should normally isolate listener identities and rotation
blast radius with listener-specific Secrets.

### 10.3 Deploy the KRaft controller

This single controller is disposable and has no quorum redundancy:

```bash
install -d -m 700 "$PKI_ROOT/manifests"

cat > "$PKI_ROOT/manifests/kraftcontroller.yaml" <<'YAML'
apiVersion: platform.confluent.io/v1beta1
kind: KRaftController
metadata:
  name: kraftcontroller
  namespace: oauth-mtls-lab
  annotations:
    platform.confluent.io/use-log4j1: "true"
spec:
  replicas: 1
  image:
    application: docker.io/confluentinc/cp-server:7.9.8
    init: docker.io/confluentinc/confluent-init-container:3.3.0
    pullPolicy: IfNotPresent
  dataVolumeCapacity: 10G
  storageClass:
    name: standard
  oneReplicaPerNode: false
  tls:
    secretRef: tls-kraftcontroller
  listeners:
    controller:
      authentication:
        type: mtls
        principalMappingRules:
          - 'RULE:.*CN[ ]*=[ ]*([a-zA-Z0-9._-]+).*/$1/'
          - DEFAULT
        mtls:
          sslClientAuthentication: required
      tls:
        enabled: true
YAML

kubectl apply --dry-run=server \
  -f "$PKI_ROOT/manifests/kraftcontroller.yaml"
kubectl apply -f "$PKI_ROOT/manifests/kraftcontroller.yaml"

kubectl -n "$LAB_NS" wait \
  --for=create pod/kraftcontroller-0 \
  --timeout=10m

kubectl -n "$LAB_NS" wait \
  --for=condition=Ready pod/kraftcontroller-0 \
  --timeout=15m
kubectl -n "$LAB_NS" get kraftcontroller,pod,pvc -o wide
```

If it does not become Ready, stop before deploying Kafka:

```bash
kubectl -n "$LAB_NS" describe pod kraftcontroller-0
kubectl -n "$LAB_NS" logs kraftcontroller-0 \
  -c config-init-container --tail=200
kubectl -n "$LAB_NS" logs kraftcontroller-0 \
  -c kraftcontroller --tail=200
kubectl -n "$LAB_NS" get events \
  --sort-by=.metadata.creationTimestamp | tail -50
```

### 10.4 Deploy Kafka with one dedicated OAuth listener

The listener on `9094` is server-authenticated TLS plus OAuth. It deliberately
does not request a TLS client certificate. The broker trusts Keycloak HTTPS
through the mounted Java truststore and validates JWT signatures with JWKS.

```bash
cat > "$PKI_ROOT/manifests/kafka.yaml" <<'YAML'
apiVersion: platform.confluent.io/v1beta1
kind: Kafka
metadata:
  name: kafka
  namespace: oauth-mtls-lab
  annotations:
    platform.confluent.io/use-log4j1: "true"
    platform.confluent.io/broker-id-offset: "100"
spec:
  replicas: 1
  image:
    application: docker.io/confluentinc/cp-server:7.9.8
    init: docker.io/confluentinc/confluent-init-container:3.3.0
    pullPolicy: IfNotPresent
  dataVolumeCapacity: 10G
  storageClass:
    name: standard
  oneReplicaPerNode: false

  tls:
    secretRef: tls-kafka

  mountedVolumes:
    volumes:
      - name: idp-jvm-truststore
        secret:
          secretName: idp-jvm-truststore
    volumeMounts:
      - name: idp-jvm-truststore
        mountPath: /mnt/idp-trust
        readOnly: true

  listeners:
    internal:
      authentication:
        type: mtls
        principalMappingRules:
          - 'RULE:.*CN[ ]*=[ ]*([a-zA-Z0-9._-]+).*/$1/'
          - DEFAULT
        mtls:
          sslClientAuthentication: required
      tls:
        enabled: true

    replication:
      authentication:
        type: mtls
        principalMappingRules:
          - 'RULE:.*CN[ ]*=[ ]*([a-zA-Z0-9._-]+).*/$1/'
          - DEFAULT
        mtls:
          sslClientAuthentication: required
      tls:
        enabled: true

    custom:
      - name: oauth
        port: 9094
        authentication:
          type: oauth
          oauthSettings:
            audience: kafka
            expectedIssuer: https://keycloak.oauth-mtls-lab.svc.cluster.local:8443/realms/cfk-oauth
            jwksEndpointUri: https://keycloak.oauth-mtls-lab.svc.cluster.local:8443/realms/cfk-oauth/protocol/openid-connect/certs
            subClaimName: azp
            groupsClaimName: groups
        tls:
          enabled: true

  dependencies:
    kRaftController:
      clusterRef:
        name: kraftcontroller
        namespace: oauth-mtls-lab
      controllerListener:
        authentication:
          type: mtls
        tls:
          enabled: true

  metricReporter:
    enabled: false

  services:
    kafkaRest:
      tls:
        enabled: true

  configOverrides:
    jvm:
      - -Djavax.net.ssl.trustStoreType=JKS
      - -Djavax.net.ssl.trustStore=/mnt/idp-trust/truststore.jks
      - -Djavax.net.ssl.trustStorePassword=changeit
      - -Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=https://keycloak.oauth-mtls-lab.svc.cluster.local:8443/realms/cfk-oauth/protocol/openid-connect/certs
    server:
      - inter.broker.protocol.version=3.9
      - default.replication.factor=1
      - min.insync.replicas=1
      - offsets.topic.replication.factor=1
      - transaction.state.log.replication.factor=1
      - transaction.state.log.min.isr=1
      - auto.create.topics.enable=false
      - unclean.leader.election.enable=false
YAML

kubectl apply --dry-run=server \
  -f "$PKI_ROOT/manifests/kafka.yaml"
kubectl apply -f "$PKI_ROOT/manifests/kafka.yaml"

kubectl -n "$LAB_NS" wait \
  --for=create pod/kafka-0 \
  --timeout=10m

kubectl -n "$LAB_NS" wait \
  --for=condition=Ready pod/kafka-0 \
  --timeout=20m
kubectl -n "$LAB_NS" get kafka,kraftcontroller,pod,service,pvc -o wide
```

The OAuth endpoint for Approach A is:

```text
kafka.oauth-mtls-lab.svc.cluster.local:9094
```

Confirm that CFK exposed it and that the broker loaded the expected listener:

```bash
kubectl -n "$LAB_NS" get service kafka \
  -o jsonpath='{range .spec.ports[*]}{.name}{"\t"}{.port}{"\n"}{end}'

kubectl -n "$LAB_NS" logs kafka-0 -c kafka --tail=300 |
  grep -Ei 'oauth|9094|jwks|started|error|exception'
```

If Kafka is not Ready, inspect all four evidence sources before changing the
manifest:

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

Proceed to section 12 to deploy and test the client.

## 11. Approach B: add an OAuth listener to a healthy mTLS Kafka cluster

Choose this branch to avoid a second Kafka/KRaft deployment. It adds Keycloak,
one test Pod, and one Kafka listener. It does **not** change the authentication
of the existing internal, replication, or controller listeners.

The commands below intentionally require you to discover and name a healthy
candidate rather than assuming an old namespace still exists.

### 11.1 Discover the target and pass the health gate

```bash
kubectl get kafka,kraftcontroller -A
kubectl get pods -A \
  -l confluent-platform=true \
  -o custom-columns='NS:.metadata.namespace,NAME:.metadata.name,READY:.status.containerStatuses[*].ready,PHASE:.status.phase,NODE:.spec.nodeName'
```

Set these values only after finding a healthy target:

```bash
export EXISTING_NS="replace-with-healthy-kafka-namespace"
export KAFKA_NAME=kafka
export EXISTING_KAFKA_MANIFEST="/replace/with/source-kafka.yaml"
export EXISTING_HEALTH_GATE_SCRIPT="/replace/with/executable-health-gate.sh"

# This branch's certificate and Service commands intentionally target the
# repository's conventional CR/Service name.
test "$KAFKA_NAME" = kafka
```

For the repository's existing `production-mtls` environment, the health-gate
path is `production-mtls/02-security/scripts/health-gate.sh`. Export that
script's required `EXPECTED_CONTEXT`, `MTLS_NAMESPACE`, and related variables
before using it. For any other target, supply an executable wrapper that fails
unless its KRaft quorum, URP/unavailable-partition checks, and authenticated
produce/consume probe all pass.

Do not continue until the CR, StatefulSet, Pods, PVCs, and certificates are all
healthy:

```bash
test -n "$EXISTING_NS"
test -f "$EXISTING_KAFKA_MANIFEST"
test -x "$EXISTING_HEALTH_GATE_SCRIPT"

kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -o wide
kubectl -n "$EXISTING_NS" get statefulset "$KAFKA_NAME" -o wide
kubectl -n "$EXISTING_NS" get pods -l app=kafka -o wide
kubectl -n "$EXISTING_NS" get pvc -l type=kafka -o wide

kubectl -n "$EXISTING_NS" wait \
  --for=condition=Ready pod \
  -l app=kafka \
  --timeout=10m

kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -o yaml |
  sed -n '/^status:/,$p'

KAFKA_JSON=$(kubectl -n "$EXISTING_NS" get \
  kafka "$KAFKA_NAME" -o json)

KRAFT_NAME=$(printf '%s' "$KAFKA_JSON" |
  jq -r '.spec.dependencies.kRaftController.clusterRef.name // empty')
KRAFT_NS=$(printf '%s' "$KAFKA_JSON" |
  jq -r --arg fallback "$EXISTING_NS" \
    '.spec.dependencies.kRaftController.clusterRef.namespace // $fallback')

test -n "$KRAFT_NAME"
test -n "$KRAFT_NS"

printf '%s' "$KAFKA_JSON" |
jq -e '
  .spec.listeners.internal.authentication.type == "mtls" and
  .spec.listeners.internal.authentication.mtls.sslClientAuthentication == "required" and
  .spec.listeners.replication.authentication.type == "mtls" and
  .spec.listeners.replication.authentication.mtls.sslClientAuthentication == "required" and
  .spec.dependencies.kRaftController.controllerListener.authentication.type == "mtls" and
  ((.spec.authorization // {}) | length == 0) and
  ([.spec.configOverrides.server[]? |
    select(test("authorizer|super[.]users"; "i"))] | length == 0)
'

kubectl -n "$KRAFT_NS" get kraftcontroller "$KRAFT_NAME" -o json |
jq -e '
  .spec.listeners.controller.authentication.type == "mtls" and
  .spec.listeners.controller.authentication.mtls.sslClientAuthentication == "required"
'

TRUSTSTORE_CONFLICT=no

if grep -nE 'javax\.net\.ssl\.trustStore(Type|Password)?=' \
     "$EXISTING_KAFKA_MANIFEST" || \
   kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -o json |
     jq -r '.spec.configOverrides.jvm[]?' |
     grep -E 'javax\.net\.ssl\.trustStore(Type|Password)?='
then
  echo 'STOP: Kafka already has a global JVM truststore; design one merged truststore instead of adding a competing -D flag.' >&2
  TRUSTSTORE_CONFLICT=yes
fi

test "$TRUSTSTORE_CONFLICT" = no

OVERLAY_NAME_COLLISION=no

if grep -nE 'idp-jvm-truststore|/mnt/idp-trust|tls-kafka-oauth' \
  "$EXISTING_KAFKA_MANIFEST" || \
   printf '%s' "$KAFKA_JSON" |
     jq -e '
       any(.spec.mountedVolumes.volumes[]?;
         .name == "idp-jvm-truststore") or
       any(.spec.mountedVolumes.volumeMounts[]?;
         .name == "idp-jvm-truststore" or
         .mountPath == "/mnt/idp-trust")
     ' >/dev/null || \
   kubectl -n "$EXISTING_NS" get secret \
     tls-kafka-oauth >/dev/null 2>&1 || \
   kubectl -n "$EXISTING_NS" get secret \
     idp-jvm-truststore >/dev/null 2>&1
then
  echo 'STOP: an overlay name/path/Secret already exists; identify its owner instead of overwriting it.' >&2
  OVERLAY_NAME_COLLISION=yes
fi

test "$OVERLAY_NAME_COLLISION" = no
```

Run the existing cluster's normal quorum, under-replicated-partition, and
producer/consumer checks using its current mTLS administrator profile. A green
Pod alone is not a sufficient pre-change health gate.

Verify that this already has a global user-provided TLS Secret and that the new
name and port are unused. This branch intentionally does not cover an
autogenerated-only or listener-only TLS layout:

```bash
kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" \
  -o jsonpath='globalTLSSecret={.spec.tls.secretRef}{"\n"}autogenerated={.spec.tls.autoGeneratedCerts}{"\n"}{range .spec.listeners.custom[*]}custom={.name}:{.port}{"\n"}{end}'

kubectl -n "$EXISTING_NS" get service kafka \
  -o jsonpath='{range .spec.ports[*]}{.name}{"\t"}{.port}{"\n"}{end}'

printf '%s' "$KAFKA_JSON" |
jq -e '
  ((.spec.listeners.custom // []) |
    all(.name != "oauth" and .port != 9094))
'

kubectl -n "$EXISTING_NS" get service kafka -o json |
jq -e '.spec.ports | all(.port != 9094)'

GLOBAL_TLS_SECRET=$(printf '%s' "$KAFKA_JSON" |
  jq -r '.spec.tls.secretRef // empty')

test -n "$GLOBAL_TLS_SECRET"

install -d -m 700 "$PKI_ROOT/existing-kafka-preflight"

kubectl -n "$EXISTING_NS" get secret "$GLOBAL_TLS_SECRET" \
  -o jsonpath='{.data.fullchain\.pem}' |
openssl base64 -d -A \
  > "$PKI_ROOT/existing-kafka-preflight/fullchain.pem"

kubectl -n "$EXISTING_NS" get secret "$GLOBAL_TLS_SECRET" \
  -o jsonpath='{.data.cacerts\.pem}' |
openssl base64 -d -A \
  > "$PKI_ROOT/existing-kafka-preflight/cacerts.pem"

openssl verify \
  -CAfile "$PKI_ROOT/existing-kafka-preflight/cacerts.pem" \
  "$PKI_ROOT/existing-kafka-preflight/fullchain.pem"

openssl x509 \
  -in "$PKI_ROOT/existing-kafka-preflight/fullchain.pem" \
  -checkend 86400 \
  -noout

openssl x509 \
  -in "$PKI_ROOT/existing-kafka-preflight/fullchain.pem" \
  -checkhost "kafka.$EXISTING_NS.svc.cluster.local" \
  -noout
```

Hard stops:

- there is no global user-provided TLS identity;
- any listener is already named `oauth`;
- port `9094` is already in use;
- Kafka or KRaft is degraded;
- the target namespace is not watched by the existing CFK operator;
- a controlled sequential Kafka roll is not acceptable now;
- the source or live Kafka configuration already supplies a global JVM
  truststore and a reviewed merged truststore has not been designed;
- Kafka has other outbound HTTPS dependencies that need nonstandard enterprise
  roots which are not present in the composite truststore;
- internal, replication, Kafka-to-KRaft, or KRaft controller authentication is
  not mandatory mTLS, or Kafka authorization is already enabled.

Confirm operator scope:

```bash
kubectl -n "$CFK_NS" get deployment confluent-operator \
  -o jsonpath='{.spec.template.spec.containers[0].args}{"\n"}'

helm get values "$CFK_RELEASE" -n "$CFK_NS" -o json |
jq -e --arg ns "$EXISTING_NS" \
  '(.namespaceList // []) | index($ns) != null'

kubectl -n "$CFK_NS" get deployment confluent-operator -o json |
jq -e --arg ns "$EXISTING_NS" '
  [.spec.template.spec.containers[].args[]?] |
  any(contains($ns))
'
```

Unlike Approach A, do not add `oauth-mtls-lab` to the operator watch list just
for Keycloak or the test Pod; neither is a CFK custom resource. The existing
Kafka namespace must already be present in the list.

The preceding commands expose each fact separately for learning and
troubleshooting. Run this authoritative fail-fast gate before creating either
overlay Secret. It repeats the safety-critical assertions in one subshell,
checks that the live broker image exactly matches the image from which the
composite Java truststore was built, and records the Kafka UID that the later
apply step must still target:

```bash
export APPROACH_B_PREFLIGHT="$PKI_ROOT/approach-b-preflight.ok"

run_approach_b_preflight() (
  set -eu
  set -o pipefail

  test "$LAB_NS" = oauth-mtls-lab
  test -n "$EXISTING_NS"
  test "$EXISTING_NS" != "$LAB_NS"
  test "$KAFKA_NAME" = kafka
  test -f "$EXISTING_KAFKA_MANIFEST"
  test -x "$EXISTING_HEALTH_GATE_SCRIPT"
  test -s "$PKI_ROOT/kube-context.id"
  test "$(kubectl config current-context)" = \
    "$(cat "$PKI_ROOT/kube-context.id")"

  kafka_json=$(kubectl -n "$EXISTING_NS" get \
    kafka "$KAFKA_NAME" -o json)
  kafka_uid=$(printf '%s' "$kafka_json" | jq -r '.metadata.uid')
  kafka_generation=$(printf '%s' "$kafka_json" |
    jq -r '.metadata.generation')
  live_image=$(printf '%s' "$kafka_json" |
    jq -r '.spec.image.application // empty')
  kafka_spec_hash=$(printf '%s' "$kafka_json" |
    jq -S -c '.spec' |
    shasum -a 256 |
    awk '{print $1}')

  test -n "$kafka_uid"
  test -n "$kafka_generation"
  test -n "$kafka_spec_hash"
  test "$live_image" = "$CP_IMAGE" || {
    echo "STOP: the live image '$live_image' differs from the truststore source '$CP_IMAGE'." >&2
    exit 1
  }

  kubectl -n "$EXISTING_NS" wait \
    --for=condition=Ready pod \
    -l app=kafka \
    --timeout=10m

  printf '%s' "$kafka_json" | jq -e '
    .spec.listeners.internal.authentication.type == "mtls" and
    .spec.listeners.internal.authentication.mtls.sslClientAuthentication == "required" and
    .spec.listeners.replication.authentication.type == "mtls" and
    .spec.listeners.replication.authentication.mtls.sslClientAuthentication == "required" and
    .spec.dependencies.kRaftController.controllerListener.authentication.type == "mtls" and
    ((.spec.authorization // {}) | length == 0) and
    ([.spec.configOverrides.server[]? |
      select(test("authorizer|super[.]users"; "i"))] | length == 0) and
    ((.spec.listeners.custom // []) |
      all(.name != "oauth" and .port != 9094))
  '

  kraft_name=$(printf '%s' "$kafka_json" |
    jq -r '.spec.dependencies.kRaftController.clusterRef.name // empty')
  kraft_ns=$(printf '%s' "$kafka_json" |
    jq -r --arg fallback "$EXISTING_NS" \
      '.spec.dependencies.kRaftController.clusterRef.namespace // $fallback')
  test -n "$kraft_name"

  kubectl -n "$kraft_ns" get kraftcontroller "$kraft_name" -o json |
    jq -e '
      .spec.listeners.controller.authentication.type == "mtls" and
      .spec.listeners.controller.authentication.mtls.sslClientAuthentication == "required"
    '

  kubectl -n "$EXISTING_NS" get service kafka -o json |
    jq -e '.spec.ports | all(.port != 9094)'

  global_tls_secret=$(printf '%s' "$kafka_json" |
    jq -r '.spec.tls.secretRef // empty')
  test -n "$global_tls_secret"

  if grep -qE 'javax\.net\.ssl\.trustStore(Type|Password)?=' \
       "$EXISTING_KAFKA_MANIFEST" ||
     printf '%s' "$kafka_json" |
       jq -r '.spec.configOverrides.jvm[]?' |
       grep -qE 'javax\.net\.ssl\.trustStore(Type|Password)?='
  then
    echo 'STOP: Kafka already has a global JVM truststore.' >&2
    exit 1
  fi

  if grep -qE 'idp-jvm-truststore|/mnt/idp-trust|tls-kafka-oauth' \
       "$EXISTING_KAFKA_MANIFEST" ||
     printf '%s' "$kafka_json" | jq -e '
       any(.spec.mountedVolumes.volumes[]?;
         .name == "idp-jvm-truststore") or
       any(.spec.mountedVolumes.volumeMounts[]?;
         .name == "idp-jvm-truststore" or
         .mountPath == "/mnt/idp-trust")
     ' >/dev/null ||
     kubectl -n "$EXISTING_NS" get secret tls-kafka-oauth \
       >/dev/null 2>&1 ||
     kubectl -n "$EXISTING_NS" get secret idp-jvm-truststore \
       >/dev/null 2>&1
  then
    echo 'STOP: an overlay name, path, or Secret already exists.' >&2
    exit 1
  fi

  helm get values "$CFK_RELEASE" -n "$CFK_NS" -o json |
    jq -e --arg ns "$EXISTING_NS" \
      '(.namespaceList // []) | index($ns) != null'

  kubectl -n "$CFK_NS" get deployment confluent-operator -o json |
    jq -e --arg ns "$EXISTING_NS" '
      [.spec.template.spec.containers[].args[]?] |
      any(contains($ns))
    '

  install -d -m 700 "$PKI_ROOT/existing-kafka-preflight"

  kubectl -n "$EXISTING_NS" get secret "$global_tls_secret" \
    -o jsonpath='{.data.fullchain\.pem}' |
    openssl base64 -d -A \
      > "$PKI_ROOT/existing-kafka-preflight/fullchain.pem"

  kubectl -n "$EXISTING_NS" get secret "$global_tls_secret" \
    -o jsonpath='{.data.cacerts\.pem}' |
    openssl base64 -d -A \
      > "$PKI_ROOT/existing-kafka-preflight/cacerts.pem"

  openssl verify \
    -CAfile "$PKI_ROOT/existing-kafka-preflight/cacerts.pem" \
    "$PKI_ROOT/existing-kafka-preflight/fullchain.pem"
  openssl x509 \
    -in "$PKI_ROOT/existing-kafka-preflight/fullchain.pem" \
    -checkend 86400 -noout
  openssl x509 \
    -in "$PKI_ROOT/existing-kafka-preflight/fullchain.pem" \
    -checkhost "kafka.$EXISTING_NS.svc.cluster.local" -noout

  "$EXISTING_HEALTH_GATE_SCRIPT"

  printf '%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$(kubectl config current-context)" \
    "$EXISTING_NS" "$kafka_uid" "$kafka_generation" \
    "$live_image" "$kafka_spec_hash" \
    > "$APPROACH_B_PREFLIGHT"
  chmod 600 "$APPROACH_B_PREFLIGHT"
)

rm -f "$APPROACH_B_PREFLIGHT"
run_approach_b_preflight
test -s "$APPROACH_B_PREFLIGHT"
echo "PASS: recorded Approach B preflight at $APPROACH_B_PREFLIGHT"
```

The health-gate script is deliberately executed before the marker is written;
a green Kubernetes Pod alone cannot authorize this overlay.

Capture rollback evidence outside Git:

```bash
cp -p "$EXISTING_KAFKA_MANIFEST" \
  "$PKI_ROOT/kafka-source.before-oauth.yaml"
chmod 600 "$PKI_ROOT/kafka-source.before-oauth.yaml"

kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -o yaml \
  > "$PKI_ROOT/kafka.before-oauth.yaml"
kubectl -n "$EXISTING_NS" get statefulset "$KAFKA_NAME" -o yaml \
  > "$PKI_ROOT/kafka-statefulset.before-oauth.yaml"
kubectl -n "$EXISTING_NS" get pods -l app=kafka \
  -o custom-columns='NAME:.metadata.name,UID:.metadata.uid,REVISION:.metadata.labels.controller-revision-hash,READY:.status.containerStatuses[0].ready' \
  | tee "$PKI_ROOT/kafka-pods.before-oauth.txt"
kubectl -n "$EXISTING_NS" get pvc -l type=kafka \
  -o custom-columns='PVC:.metadata.name,UID:.metadata.uid,PV:.spec.volumeName,STATUS:.status.phase' \
  | tee "$PKI_ROOT/kafka-pvcs.before-oauth.txt"
```

### 11.2 Issue a listener-specific Kafka server certificate

This approach deliberately gives the new listener its own certificate and
private key. It is signed by the lab CA, so the test client can trust Keycloak
and the OAuth Kafka endpoint through one public CA without receiving any client
certificate.

The SANs cover the exact internal bootstrap service plus every ordinal through
the headless-service wildcard:

```bash
export OAUTH_LISTENER_PKI="$PKI_ROOT/kafka-oauth-listener"
install -d -m 700 "$OAUTH_LISTENER_PKI"

cat > "$OAUTH_LISTENER_PKI/openssl.cnf" <<EOF
[req]
prompt = no
distinguished_name = dn
req_extensions = req_ext

[dn]
CN = kafka.$EXISTING_NS.svc.cluster.local
O = CFK Learning Lab

[req_ext]
subjectAltName = @alt_names

[leaf_ext]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid,issuer
subjectAltName = @alt_names

[alt_names]
DNS.1 = kafka
DNS.2 = kafka.$EXISTING_NS
DNS.3 = kafka.$EXISTING_NS.svc
DNS.4 = kafka.$EXISTING_NS.svc.cluster.local
DNS.5 = *.kafka.$EXISTING_NS.svc.cluster.local
EOF

openssl genpkey \
  -algorithm RSA \
  -pkeyopt rsa_keygen_bits:3072 \
  -out "$OAUTH_LISTENER_PKI/privkey.pem"

openssl req \
  -new \
  -sha256 \
  -key "$OAUTH_LISTENER_PKI/privkey.pem" \
  -config "$OAUTH_LISTENER_PKI/openssl.cnf" \
  -out "$OAUTH_LISTENER_PKI/listener.csr.pem"

openssl x509 \
  -req \
  -sha256 \
  -days 30 \
  -in "$OAUTH_LISTENER_PKI/listener.csr.pem" \
  -CA "$PKI_ROOT/ca/ca.pem" \
  -CAkey "$PKI_ROOT/ca/ca-key.pem" \
  -passin "file:$PKI_ROOT/ca/ca-passphrase" \
  -CAserial "$PKI_ROOT/ca/ca.srl" \
  -extfile "$OAUTH_LISTENER_PKI/openssl.cnf" \
  -extensions leaf_ext \
  -out "$OAUTH_LISTENER_PKI/listener.crt.pem"

install -m 644 \
  "$OAUTH_LISTENER_PKI/listener.crt.pem" \
  "$OAUTH_LISTENER_PKI/fullchain.pem"

install -m 644 \
  "$PKI_ROOT/ca/ca.pem" \
  "$OAUTH_LISTENER_PKI/cacerts.pem"
chmod 600 "$OAUTH_LISTENER_PKI/privkey.pem"

openssl verify \
  -CAfile "$OAUTH_LISTENER_PKI/cacerts.pem" \
  -purpose sslserver \
  "$OAUTH_LISTENER_PKI/listener.crt.pem"

openssl x509 \
  -in "$OAUTH_LISTENER_PKI/listener.crt.pem" \
  -checkhost "kafka.$EXISTING_NS.svc.cluster.local" \
  -noout
```

Publish it in the existing Kafka namespace, and copy only the Keycloak public
CA truststore there. The CA private key never enters either namespace.

```bash
publish_approach_b_secrets() {
  test "$LAB_NS" = oauth-mtls-lab || return 1
  test -n "$EXISTING_NS" || return 1
  test "$EXISTING_NS" != "$LAB_NS" || return 1
  test "$KAFKA_NAME" = kafka || return 1
  test -s "$APPROACH_B_PREFLIGHT" || return 1
  test -s "$PKI_ROOT/kube-context.id" || return 1
  test "$(kubectl config current-context)" = \
    "$(cat "$PKI_ROOT/kube-context.id")" || return 1

  IFS=$'\t' read -r preflight_context preflight_ns \
    preflight_kafka_uid preflight_generation preflight_image \
    preflight_spec_hash < "$APPROACH_B_PREFLIGHT"

  current_kafka_json=$(kubectl -n "$EXISTING_NS" get \
    kafka "$KAFKA_NAME" -o json) || return 1
  current_spec_hash=$(printf '%s' "$current_kafka_json" |
    jq -S -c '.spec' |
    shasum -a 256 |
    awk '{print $1}')

  test "$preflight_context" = "$(kubectl config current-context)" &&
  test "$preflight_ns" = "$EXISTING_NS" &&
  test "$preflight_image" = "$CP_IMAGE" &&
  test "$preflight_kafka_uid" = \
    "$(printf '%s' "$current_kafka_json" | jq -r '.metadata.uid')" &&
  test "$preflight_generation" = \
    "$(printf '%s' "$current_kafka_json" | jq -r '.metadata.generation')" &&
  test "$preflight_spec_hash" = "$current_spec_hash" || {
    echo 'STOP: context or live Kafka spec changed after preflight.' >&2
    return 1
  }

  test -s "$OAUTH_LISTENER_PKI/fullchain.pem" || return 1
  test -s "$OAUTH_LISTENER_PKI/privkey.pem" || return 1
  test -s "$OAUTH_LISTENER_PKI/cacerts.pem" || return 1
  test -s "$PKI_ROOT/idp-truststore.jks" || return 1

  kubectl -n "$EXISTING_NS" create secret generic tls-kafka-oauth \
    --from-file=fullchain.pem="$OAUTH_LISTENER_PKI/fullchain.pem" \
    --from-file=privkey.pem="$OAUTH_LISTENER_PKI/privkey.pem" \
    --from-file=cacerts.pem="$OAUTH_LISTENER_PKI/cacerts.pem" || return 1

  kubectl -n "$EXISTING_NS" create secret generic idp-jvm-truststore \
    --from-file=truststore.jks="$PKI_ROOT/idp-truststore.jks" \
    --from-file=ca.pem="$PKI_ROOT/ca/ca.pem" || return 1

  kubectl -n "$EXISTING_NS" get secret \
    tls-kafka-oauth idp-jvm-truststore
}

publish_approach_b_secrets
```

### 11.3 Add, do not mutate, the listener in the source manifest

Edit the authoritative Kafka manifest specified by
`$EXISTING_KAFKA_MANIFEST`. Merge these fields into the existing maps and
lists. Do not replace any existing `mountedVolumes`, listeners,
`configOverrides.jvm`, or unrelated configuration.

```yaml
spec:
  mountedVolumes:
    volumes:
      # Append to any existing volumes.
      - name: idp-jvm-truststore
        secret:
          secretName: idp-jvm-truststore
    volumeMounts:
      # Append to any existing volumeMounts.
      - name: idp-jvm-truststore
        mountPath: /mnt/idp-trust
        readOnly: true

  listeners:
    # Leave internal and replication exactly as they are.
    custom:
      # Append to any existing custom listeners.
      - name: oauth
        port: 9094
        authentication:
          type: oauth
          oauthSettings:
            audience: kafka
            expectedIssuer: https://keycloak.oauth-mtls-lab.svc.cluster.local:8443/realms/cfk-oauth
            jwksEndpointUri: https://keycloak.oauth-mtls-lab.svc.cluster.local:8443/realms/cfk-oauth/protocol/openid-connect/certs
            subClaimName: azp
            groupsClaimName: groups
        tls:
          enabled: true
          secretRef: tls-kafka-oauth

  configOverrides:
    jvm:
      # Append to any existing JVM arguments.
      - -Djavax.net.ssl.trustStoreType=JKS
      - -Djavax.net.ssl.trustStore=/mnt/idp-trust/truststore.jks
      - -Djavax.net.ssl.trustStorePassword=changeit
      - -Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=https://keycloak.oauth-mtls-lab.svc.cluster.local:8443/realms/cfk-oauth/protocol/openid-connect/certs
```

There is no `tokenEndpointUri` or OAuth client Secret in the listener's
server-side settings. Kafka receives tokens from clients and validates them;
Kafka is not obtaining a token for this client-facing path.

Validate the actual edited file before changing the cluster:

```bash
kubectl apply --dry-run=server -f "$EXISTING_KAFKA_MANIFEST"

if kubectl diff -f "$EXISTING_KAFKA_MANIFEST"
then
  DIFF_STATUS=0
else
  DIFF_STATUS=$?
fi

test "$DIFF_STATUS" -le 1
echo "kubectlDiffExit=$DIFF_STATUS (0=no difference, 1=expected difference)"
```

The diff should add one volume, one mount, one custom listener, three JVM
truststore arguments, and one OAuth endpoint allowlist argument. It must not
change existing KRaft, internal-listener, replication-listener, replica, PVC,
or storage settings. `kubectl diff` exit `1` means differences were found; an
exit greater than `1` is an error.

Apply only during an approved maintenance window:

```bash
apply_approach_b_listener() {
  test "$LAB_NS" = oauth-mtls-lab || return 1
  test -n "$EXISTING_NS" || return 1
  test "$EXISTING_NS" != "$LAB_NS" || return 1
  test "$KAFKA_NAME" = kafka || return 1
  test -f "$EXISTING_KAFKA_MANIFEST" || return 1
  test -s "$APPROACH_B_PREFLIGHT" || {
    echo 'STOP: the authoritative Approach B preflight was not recorded.' >&2
    return 1
  }
  test -s "$PKI_ROOT/kube-context.id" || return 1
  test "$(kubectl config current-context)" = \
    "$(cat "$PKI_ROOT/kube-context.id")" || return 1

  IFS=$'\t' read -r preflight_context preflight_ns \
    preflight_kafka_uid preflight_generation preflight_image \
    preflight_spec_hash < "$APPROACH_B_PREFLIGHT"

  test "$preflight_context" = "$(kubectl config current-context)" || return 1
  test "$preflight_ns" = "$EXISTING_NS" || return 1
  test "$preflight_image" = "$CP_IMAGE" || return 1
  current_kafka_json=$(kubectl -n "$EXISTING_NS" get \
    kafka "$KAFKA_NAME" -o json) || return 1
  current_spec_hash=$(printf '%s' "$current_kafka_json" |
    jq -S -c '.spec' |
    shasum -a 256 |
    awk '{print $1}')

  test "$preflight_kafka_uid" = \
    "$(printf '%s' "$current_kafka_json" | jq -r '.metadata.uid')" &&
  test "$preflight_generation" = \
    "$(printf '%s' "$current_kafka_json" | jq -r '.metadata.generation')" &&
  test "$preflight_spec_hash" = "$current_spec_hash" || {
    echo 'STOP: the live Kafka object changed after preflight; rerun the gate.' >&2
    return 1
  }

  kubectl apply --dry-run=server \
    -f "$EXISTING_KAFKA_MANIFEST" || return 1

  if kubectl diff -f "$EXISTING_KAFKA_MANIFEST"
  then
    diff_status=0
  else
    diff_status=$?
  fi
  test "$diff_status" = 1 || {
    echo 'STOP: expected one reviewed diff before the first apply.' >&2
    return 1
  }

  printf 'Type APPLY-oauth-listener to start the Kafka roll: '
  IFS= read -r confirmation
  test "$confirmation" = APPLY-oauth-listener || {
    echo 'Aborted.' >&2
    return 1
  }

  kubectl apply -f "$EXISTING_KAFKA_MANIFEST"
}

apply_approach_b_listener

kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -w
```

CFK performs a sequential, partitioned Kafka roll because the listener and JVM
configuration changed. Pod names and PVCs remain stable, but each replaced Pod
gets a new UID. A single `kubectl rollout status` can return after only the
current partition completes, so it is not the full completion gate for a
CFK-controlled staged roll.

In a second terminal, wait for the final StatefulSet state:

```bash
deadline=$((SECONDS + 1800))

while (( SECONDS < deadline ))
do
  state=$(kubectl -n "$EXISTING_NS" get statefulset "$KAFKA_NAME" -o json)
  replicas=$(printf '%s' "$state" | jq -r '.spec.replicas // 0')
  ready=$(printf '%s' "$state" | jq -r '.status.readyReplicas // 0')
  updated=$(printf '%s' "$state" | jq -r '.status.updatedReplicas // 0')
  available=$(printf '%s' "$state" | jq -r '.status.availableReplicas // 0')
  partition=$(printf '%s' "$state" | jq -r \
    '.spec.updateStrategy.rollingUpdate.partition // 0')
  current=$(printf '%s' "$state" | jq -r '.status.currentRevision // ""')
  revision=$(printf '%s' "$state" | jq -r '.status.updateRevision // ""')

  printf 'replicas=%s ready=%s updated=%s available=%s partition=%s current=%s target=%s\n' \
    "$replicas" "$ready" "$updated" "$available" \
    "$partition" "$current" "$revision"

  if [ "$partition" = 0 ] && \
     [ "$ready" = "$replicas" ] && \
     [ "$updated" = "$replicas" ] && \
     [ "$available" = "$replicas" ] && \
     [ -n "$current" ] && \
     [ "$current" = "$revision" ]
  then
    break
  fi

  sleep 10
done

test "$current" = "$revision"
test "$ready" = "$replicas"
test "$updated" = "$replicas"
test "$available" = "$replicas"
test "$partition" = 0
```

Compare the post-change identity and storage evidence:

```bash
kubectl -n "$EXISTING_NS" get pods -l app=kafka \
  -o custom-columns='NAME:.metadata.name,UID:.metadata.uid,REVISION:.metadata.labels.controller-revision-hash,READY:.status.containerStatuses[0].ready'

kubectl -n "$EXISTING_NS" get pvc -l type=kafka \
  -o custom-columns='PVC:.metadata.name,UID:.metadata.uid,PV:.spec.volumeName,STATUS:.status.phase'

kubectl -n "$EXISTING_NS" get service kafka \
  -o jsonpath='{range .spec.ports[*]}{.name}{"\t"}{.port}{"\n"}{end}'
```

Expected: new Pod UIDs, the same PVC UIDs/PVs, all Pods on one final revision,
and an OAuth service port on `9094`.

### 11.4 Allow cross-namespace traffic only if a policy blocks it

The existing `production-mtls` example has ingress isolation. If the selected
Kafka namespace uses a similar policy, add a narrowly scoped allowance for the
test namespace and OAuth port:

```bash
apply_approach_b_network_policy() {
  test "$LAB_NS" = oauth-mtls-lab || return 1
  test -n "$EXISTING_NS" || return 1
  test "$EXISTING_NS" != "$LAB_NS" || return 1
  test -s "$PKI_ROOT/kube-context.id" || return 1
  test "$(kubectl config current-context)" = \
    "$(cat "$PKI_ROOT/kube-context.id")" || return 1

  if kubectl -n "$EXISTING_NS" get networkpolicy \
    allow-oauth-lab-to-kafka >/dev/null 2>&1
  then
    echo 'STOP: that NetworkPolicy name already exists; do not overwrite it.' >&2
    return 1
  fi

  kubectl -n "$EXISTING_NS" apply -f - <<'YAML'
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: allow-oauth-lab-to-kafka
  labels:
    app.kubernetes.io/managed-by: cfk-oauth-mtls-lab
spec:
  podSelector:
    matchLabels:
      app: kafka
  policyTypes:
    - Ingress
  ingress:
    - from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: oauth-mtls-lab
      ports:
        - protocol: TCP
          port: 9094
YAML
}

apply_approach_b_network_policy
```

Also ensure Kafka Pods can make egress HTTPS connections to Keycloak `8443`
if an egress policy exists. Do not add this policy when no policy isolates the
traffic merely for decoration.

For Approach B, the test bootstrap endpoint is:

```bash
export BOOTSTRAP_ENDPOINT="kafka.$EXISTING_NS.svc.cluster.local:9094"
```

Proceed to section 12.

## 12. Deploy the OAuth test client for either approach

Set the endpoint for the branch you actually completed:

```bash
# Approach A only:
export BOOTSTRAP_ENDPOINT=kafka.oauth-mtls-lab.svc.cluster.local:9094

# Approach B only; do not run this line for Approach A:
# export BOOTSTRAP_ENDPOINT="kafka.$EXISTING_NS.svc.cluster.local:9094"
```

The Kafka OAuth listener and Keycloak HTTPS certificate are both signed by the
lab CA. Publish a trust-only client Secret; it contains no client certificate
and no private key:

```bash
kubectl -n "$LAB_NS" create secret generic oauth-client-truststore \
  --from-file=truststore.jks="$PKI_ROOT/idp-truststore.jks" \
  --from-file=ca.pem="$PKI_ROOT/ca/ca.pem"

kubectl -n "$LAB_NS" create configmap oauth-test-settings \
  --from-literal=bootstrapEndpoint="$BOOTSTRAP_ENDPOINT" \
  --from-literal=tokenEndpoint="$OAUTH_TOKEN_ENDPOINT"
```

Deploy a long-running CLI Pod. At startup it renders one Kafka client profile
from the mounted Kubernetes Secret into an in-memory `emptyDir`. The source
Secret remains read-only.

```bash
kubectl apply -f - <<'YAML'
apiVersion: v1
kind: ServiceAccount
metadata:
  name: oauth-client
  namespace: oauth-mtls-lab
automountServiceAccountToken: false
---
apiVersion: v1
kind: Pod
metadata:
  name: oauth-client
  namespace: oauth-mtls-lab
  labels:
    app: oauth-client
spec:
  serviceAccountName: oauth-client
  automountServiceAccountToken: false
  restartPolicy: Always
  securityContext:
    runAsNonRoot: true
    runAsUser: 1000
    runAsGroup: 1000
    fsGroup: 1000
    fsGroupChangePolicy: OnRootMismatch
  containers:
    - name: client
      image: docker.io/confluentinc/cp-server:7.9.8
      imagePullPolicy: IfNotPresent
      command:
        - /bin/sh
        - -ec
      args:
        - |
          client_id=$(cat /mnt/oauth/clientId)
          client_secret=$(cat /mnt/oauth/clientSecret)

          umask 077
          cat > /mnt/config/client.properties <<EOF
          security.protocol=SASL_SSL
          sasl.mechanism=OAUTHBEARER
          sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler
          sasl.login.connect.timeout.ms=15000
          sasl.login.read.timeout.ms=15000
          sasl.oauthbearer.token.endpoint.url=${OAUTH_TOKEN_ENDPOINT}
          sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required clientId="${client_id}" clientSecret="${client_secret}";
          ssl.truststore.type=JKS
          ssl.truststore.location=/mnt/trust/truststore.jks
          ssl.truststore.password=changeit
          ssl.endpoint.identification.algorithm=https
          EOF

          unset client_id client_secret
          exec tail -f /dev/null
      env:
        - name: KAFKA_BOOTSTRAP
          valueFrom:
            configMapKeyRef:
              name: oauth-test-settings
              key: bootstrapEndpoint
        - name: OAUTH_TOKEN_ENDPOINT
          valueFrom:
            configMapKeyRef:
              name: oauth-test-settings
              key: tokenEndpoint
        - name: KAFKA_OPTS
          value: >-
            -Djavax.net.ssl.trustStoreType=JKS
            -Djavax.net.ssl.trustStore=/mnt/trust/truststore.jks
            -Djavax.net.ssl.trustStorePassword=changeit
            -Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=$(OAUTH_TOKEN_ENDPOINT)
      resources:
        requests:
          cpu: 100m
          memory: 256Mi
        limits:
          cpu: 500m
          memory: 1Gi
      securityContext:
        runAsNonRoot: true
        runAsUser: 1000
        runAsGroup: 1000
        allowPrivilegeEscalation: false
        capabilities:
          drop:
            - ALL
      volumeMounts:
        - name: oauth-credentials
          mountPath: /mnt/oauth
          readOnly: true
        - name: wrong-audience-credentials
          mountPath: /mnt/wrong-oauth
          readOnly: true
        - name: oauth-trust
          mountPath: /mnt/trust
          readOnly: true
        - name: generated-config
          mountPath: /mnt/config
  volumes:
    - name: oauth-credentials
      secret:
        secretName: oauth-kafka-cli
        defaultMode: 0440
    - name: oauth-trust
      secret:
        secretName: oauth-client-truststore
        defaultMode: 0440
    - name: wrong-audience-credentials
      secret:
        secretName: oauth-wrong-audience
        defaultMode: 0440
    - name: generated-config
      emptyDir:
        medium: Memory
YAML

kubectl -n "$LAB_NS" wait \
  --for=condition=Ready pod/oauth-client \
  --timeout=10m
kubectl -n "$LAB_NS" get pod oauth-client -o wide
```

Being `Ready` only proves that the utility container is alive. The following
steps prove TLS, token acquisition, and Kafka authentication.

### 12.1 Prove the TLS server identity first

```bash
kubectl -n "$LAB_NS" exec oauth-client -c client -- sh -ec '
  host=${KAFKA_BOOTSTRAP%:*}
  port=${KAFKA_BOOTSTRAP##*:}

  timeout 20s openssl s_client \
    -connect "$host:$port" \
    -servername "$host" \
    -verify_hostname "$host" \
    -verify_return_error \
    -CAfile /mnt/trust/ca.pem \
    </dev/null 2>/dev/null |
  openssl x509 \
    -noout -subject -issuer -serial -dates -fingerprint -sha256
'
```

Expected: the certificate is issued by the lab CA, the hostname check passes,
and the leaf is not expired. `openssl s_client` does not prove OAuth; it only
proves the TLS half of `SASL_SSL`.

### 12.2 Positive OAuth-to-Kafka test

```bash
kubectl -n "$LAB_NS" exec oauth-client -c client -- sh -ec '
  timeout 45s kafka-topics \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --command-config /mnt/config/client.properties \
    --list
'

echo "positiveExit=$?"
```

Expected: exit `0`. Then create and describe a small topic:

```bash
kubectl -n "$LAB_NS" exec oauth-client -c client -- sh -ec '
  kafka-topics \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --command-config /mnt/config/client.properties \
    --create \
    --if-not-exists \
    --topic oauth-lab-topic \
    --partitions 3 \
    --replication-factor 1

  kafka-topics \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --command-config /mnt/config/client.properties \
    --describe \
    --topic oauth-lab-topic
'
```

Produce three records:

```bash
kubectl -n "$LAB_NS" exec oauth-client -c client -- sh -ec '
  printf "oauth-record-1\noauth-record-2\noauth-record-3\n" |
  kafka-console-producer \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --producer.config /mnt/config/client.properties \
    --topic oauth-lab-topic
'
```

Consume exactly three records:

```bash
kubectl -n "$LAB_NS" exec oauth-client -c client -- sh -ec '
  timeout 45s kafka-console-consumer \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --consumer.config /mnt/config/client.properties \
    --topic oauth-lab-topic \
    --from-beginning \
    --max-messages 3 \
    --property print.partition=true \
    --property print.offset=true \
    --property print.value=true
'
```

The complete positive path is now proven:

1. the client trusted Keycloak HTTPS;
2. Keycloak accepted `kafka-cli`'s client ID and secret;
3. Keycloak issued a signed JWT with issuer and audience claims;
4. the client trusted the Kafka server certificate and verified its SAN;
5. Kafka trusted Keycloak's JWKS signature and accepted the JWT.

### 12.3 Prove this listener is OAuth, not mTLS

The client Pod intentionally has no TLS client certificate or private key:

```bash
kubectl -n "$LAB_NS" exec oauth-client -c client -- sh -ec '
  find /mnt/oauth /mnt/wrong-oauth /mnt/trust -maxdepth 1 -type f -print
  grep -E "^(security.protocol|sasl.mechanism|ssl.keystore)" \
    /mnt/config/client.properties || true
'
```

Expected files are two OAuth ID/secret pairs, the public CA bundle, and the
truststore. The profile says `SASL_SSL` and `OAUTHBEARER`; there is no
`ssl.keystore.location`. The previously successful Kafka request therefore
authenticated with a JWT, not a client certificate.

### 12.4 Negative test: wrong OAuth client secret

This test keeps DNS, TLS, issuer, audience, and Kafka endpoint correct while
changing only the OAuth credential:

```bash
kubectl -n "$LAB_NS" exec oauth-client -c client -- sh -ec '
  umask 077
  profile=/mnt/config/bad-client.$$.properties
  trap '\''rm -f "$profile"'\'' EXIT

  sed \
    '\''s/clientSecret="[^"]*"/clientSecret="definitely-wrong"/'\'' \
    /mnt/config/client.properties \
    > "$profile"

  set +e
  output=$(timeout 45s kafka-topics \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --command-config "$profile" \
    --list 2>&1)
  status=$?
  set -e

  printf "%s\n" "$output"
  echo "wrongSecretExit=$status"

  test "$status" -ne 0 || {
    echo "ERROR: the wrong OAuth client secret unexpectedly succeeded" >&2
    exit 1
  }

  printf "%s\n" "$output" |
    grep -Eiq "invalid_client|401|oauth|sasl|authentication" || {
      echo "ERROR: the command failed for an unrelated reason" >&2
      exit 1
    }

  echo "PASS: Keycloak rejected the wrong client secret."
'
```

Exit `124` by itself means only that `timeout` expired; it is not enough to
prove an authentication rejection. Retain the matching Keycloak/client error
and ensure cluster DNS and the Kubernetes API were healthy during the test.

### 12.5 Negative test: valid JWT with the wrong audience

This is the Kafka resource-server negative test. Unlike the wrong-secret test,
Keycloak accepts the second client's credentials and issues a correctly signed,
unexpired token. Its `aud` contains `not-kafka`, so Kafka must reject it because
the listener expects `kafka`.

```bash
kubectl -n "$LAB_NS" exec oauth-client -c client -- sh -ec '
  umask 077
  profile=/mnt/config/wrong-audience.$$.properties
  trap '\''rm -f "$profile"'\'' EXIT

  wrong_id=$(cat /mnt/wrong-oauth/clientId)
  wrong_secret=$(cat /mnt/wrong-oauth/clientSecret)

  sed \
    -e "s/clientId=\"[^\"]*\"/clientId=\"$wrong_id\"/" \
    -e "s/clientSecret=\"[^\"]*\"/clientSecret=\"$wrong_secret\"/" \
    /mnt/config/client.properties \
    > "$profile"

  unset wrong_id wrong_secret

  set +e
  output=$(timeout 45s kafka-topics \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --command-config "$profile" \
    --list 2>&1)
  status=$?
  set -e

  printf "%s\n" "$output"
  echo "wrongAudienceExit=$status"

  test "$status" -ne 0 || {
    echo "ERROR: Kafka accepted a JWT with the wrong audience" >&2
    exit 1
  }

  test "$status" -ne 124 || {
    echo "INCONCLUSIVE: the command merely timed out" >&2
    exit 1
  }

  printf "%s\n" "$output" |
    grep -Eiq "audience|invalid[_ -]?token|OAuthBearer|SaslAuthenticationException" || {
      echo "ERROR: failure was not clearly related to JWT validation" >&2
      exit 1
    }

  echo "PASS candidate: obtain the matching broker audience-rejection log next."
'
```

The final proof is the broker log at the same timestamp identifying an invalid
audience/token. A client-side exception without correlated broker evidence is
not enough to diagnose a production incident.

### 12.6 Correlate client, broker, and Keycloak evidence

```bash
kubectl -n "$LAB_NS" logs keycloak-0 -c keycloak \
  --since=10m --timestamps

# Approach A:
kubectl -n "$LAB_NS" logs -l app=kafka -c kafka \
  --since=10m --prefix=true |
grep -Ei 'oauth|sasl|authentication|jwt|jwks|principal|error|exception'

# Approach B:
# kubectl -n "$EXISTING_NS" logs -l app=kafka -c kafka \
#   --since=10m --prefix=true |
# grep -Ei 'oauth|sasl|authentication|jwt|jwks|principal|error|exception'
```

Normal successful authentication may be quiet at the default broker log level.
Do not enable verbose security logging permanently because tokens or sensitive
context can leak into logs. The positive operation plus controlled negative
test is stronger evidence than searching for one success string.

## 13. What is server-side and client-side OAuth here?

| Connection | OAuth client | OAuth authorization server | OAuth resource server | Configuration side used here |
|---|---|---|---|---|
| Test Pod obtains JWT | `kafka-cli` workload | Keycloak | N/A | Client ID, client secret, token endpoint in the test client |
| Test Pod calls Kafka | `kafka-cli` workload | Keycloak | Kafka `oauth:9094` | Issuer, JWKS, audience, subject claim in Kafka listener |
| Kafka calls KRaft | Kafka broker | N/A | KRaft controller | mTLS, not OAuth |
| KRaft peers form quorum | KRaft controller | N/A | KRaft controller | mTLS, not OAuth |
| Brokers replicate | Kafka broker | N/A | Kafka replication listener | mTLS, not OAuth |

“Server-side OAuth” does not mean that Kafka stores the client's secret. Kafka
validates the presented JWT's signature and claims. “Client-side OAuth” means
that the workload owns a Keycloak client identity, authenticates to the token
endpoint, obtains a token, and presents it to Kafka.

The Keycloak HTTPS certificate, Kafka listener certificate, and JWT signing key
are separate cryptographic identities:

- Keycloak HTTPS key proves the token endpoint's TLS server identity;
- Kafka TLS key proves the broker listener's TLS server identity;
- Keycloak realm signing key signs JWTs and is published as public JWKS.

Do not place a JWT signing private key in a CFK TLS Secret and do not treat a
JWKS signing certificate as a TLS CA.

### Passwordless decision after upgrading

When the full Confluent stack is upgraded to a version that supports OAuth
client assertion (CP 8.0 or newer, subject to that version's support matrix), a
workload can authenticate to Keycloak with a signed private-key assertion
instead of a shared `clientSecret`. Kafka's resource-server responsibility is
mostly unchanged: it still receives an access token and validates its issuer,
audience, lifetime, and signature through JWKS.

That future decision is:

```text
CP 7.9.x
  `-- use client_credentials + clientId/clientSecret (implemented here)

CP 8.x or newer
  |-- simplest interoperability --> keep clientId/clientSecret
  `-- stronger secret model and IdP supports private_key_jwt
        --> test client assertion in a separate listener/client first
```

Do not paste CP 8.x client-assertion fields into these CP `7.9.8` manifests.
They are intentionally not implemented by either branch in this runbook.

## 14. Troubleshooting guide

| Symptom | Most likely layer | Evidence commands | Typical correction |
|---|---|---|---|
| CFK CR remains untouched | Operator scope | Inspect operator args and operator logs | Append the namespace to the existing `namespaceList`; never install a competing operator |
| Kafka log reports PKIX/trust-anchor failure while fetching JWKS | Kafka JVM to Keycloak HTTPS | Kafka logs; `keytool -list`; discovery call with `--cacert` | Mount the composite IdP truststore and add its three JVM arguments plus the JWKS allowlist |
| `invalid_client` or HTTP 401 | Test client to token endpoint | Keycloak logs and direct token request | Verify `oauth-kafka-cli` Secret matches the imported Keycloak client; remember realm import is one-time |
| Issuer mismatch | JWT validation | Decode `iss`; compare discovery and Kafka `expectedIssuer` character for character | Use one canonical HTTPS issuer URL everywhere |
| Audience rejected | JWT validation | Decode `aud`; inspect Keycloak audience mapper; Kafka logs | Emit `kafka` and keep Kafka `audience: kafka` |
| Principal claim is missing | JWT claim mapping | Decode `azp`; inspect `subClaimName` | Keep `subClaimName: azp` for this Keycloak lab or define a stable custom claim |
| TLS hostname verification fails | Kafka listener certificate SAN | `openssl s_client -verify_hostname`; inspect certificate SAN | Reissue the leaf for the exact bootstrap and advertised broker names |
| Bootstrap succeeds, then broker metadata connections fail | Per-broker certificate/DNS | Describe topic with client debug and inspect advertised hosts | Include every broker hostname or the precise headless-service wildcard in SANs |
| CLI exits 124 | Timeout, not necessarily OAuth | Preserve CLI output; check DNS, endpoints, Pods, Keycloak, and broker logs | Fix the evidenced layer; do not label 124 alone an authentication result |
| Keycloak ConfigMap changes have no effect | Existing imported realm | Keycloak startup logs and PVC age | Use Admin API/UI, or rebuild only the explicitly disposable Keycloak data after recording secrets |
| Kafka rolls but `kubectl rollout status` reports completion after one Pod | CFK staged partition | Inspect StatefulSet partition/revisions/ready counts | Wait for partition 0, all replicas updated/Ready/available, and matching final revisions |
| OAuth succeeds but the client can create every topic | Authorization intentionally absent | Inspect Kafka authorizer/ACL/RBAC configuration | Expected for this lab; add ACLs or Confluent RBAC as a separate later phase |

General evidence bundle:

```bash
kubectl get events -A \
  --sort-by=.metadata.creationTimestamp | tail -100

kubectl -n "$LAB_NS" get pod,service,endpoints,pvc -o wide
kubectl -n "$LAB_NS" describe pod keycloak-0
kubectl -n "$LAB_NS" logs keycloak-0 -c keycloak \
  --tail=300 --timestamps

kubectl -n "$CFK_NS" logs -l app=confluent-operator \
  --all-containers --since=20m --prefix=true

kubectl -n "$LAB_NS" exec oauth-client -c client -- \
  getent hosts keycloak.oauth-mtls-lab.svc.cluster.local
```

For Approach A, add:

```bash
kubectl -n "$LAB_NS" describe kafka kafka
kubectl -n "$LAB_NS" describe kraftcontroller kraftcontroller
kubectl -n "$LAB_NS" logs kafka-0 -c kafka \
  --tail=300 --timestamps
kubectl -n "$LAB_NS" logs kraftcontroller-0 -c kraftcontroller \
  --tail=300 --timestamps
```

For Approach B, substitute `$EXISTING_NS` and collect every broker log:

```bash
kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -o yaml
kubectl -n "$EXISTING_NS" get pods -l app=kafka -o wide
kubectl -n "$EXISTING_NS" logs -l app=kafka -c kafka \
  --tail=300 --prefix=true --timestamps
```

## 15. Cleanup and rollback

### 15.1 Approach A

This branch uses `standard`, but its reclaim policy is cluster-specific. Record
the live PVC-to-PV map and reclaim policy before deleting anything:

```bash
kubectl get storageclass standard \
  -o custom-columns='NAME:.metadata.name,PROVISIONER:.provisioner,RECLAIM:.reclaimPolicy,BINDING:.volumeBindingMode'

kubectl -n "$LAB_NS" get pvc \
  -o custom-columns='PVC:.metadata.name,UID:.metadata.uid,PV:.spec.volumeName,STATUS:.status.phase'

for pv in $(kubectl -n "$LAB_NS" get pvc \
  -o jsonpath='{range .items[*]}{.spec.volumeName}{"\n"}{end}')
do
  kubectl get pv "$pv" \
    -o custom-columns='PV:.metadata.name,RECLAIM:.spec.persistentVolumeReclaimPolicy,STATUS:.status.phase'
done
```

With `Delete`, removing a bound PVC normally deletes its dynamically
provisioned PV and backing data. With `Retain`, the PV and backing data remain
and need an explicit reviewed cleanup. Either case destroys Kafka/Keycloak's
logical access to this lab data.

Gracefully remove the CFK components before deleting the namespace. The checks,
typed confirmation, deletions, and final empty-CR gate intentionally live in
one function so a failed Kafka deletion cannot fall through to KRaft or
namespace deletion:

```bash
cleanup_approach_a() {
  test -n "$LAB_NS" || return 1
  test "$LAB_NS" = oauth-mtls-lab || return 1
  test -s "$PKI_ROOT/kube-context.id" || return 1
  test "$(kubectl config current-context)" = \
    "$(cat "$PKI_ROOT/kube-context.id")" || return 1

  printf 'Type DELETE-oauth-mtls-lab to destroy the lab: '
  IFS= read -r confirmation
  test "$confirmation" = DELETE-oauth-mtls-lab || {
    echo 'Aborted.' >&2
    return 1
  }

  kubectl -n "$LAB_NS" delete pod oauth-client \
    --ignore-not-found --wait=true --timeout=5m || return 1

  kubectl -n "$LAB_NS" delete \
    kafka.platform.confluent.io/kafka \
    --wait=true --timeout=30m || return 1

  kubectl -n "$LAB_NS" delete \
    kraftcontroller.platform.confluent.io/kraftcontroller \
    --wait=true --timeout=30m || return 1

  remaining=$(
    kubectl -n "$LAB_NS" get \
      kafka.platform.confluent.io -o name
    kubectl -n "$LAB_NS" get \
      kraftcontroller.platform.confluent.io -o name
  ) || return 1

  test -z "$remaining" || {
    printf 'STOP: CFK resources remain:\n%s\n' "$remaining" >&2
    return 1
  }

  kubectl -n "$LAB_NS" get pod,pvc,secret,configmap
  kubectl delete namespace "$LAB_NS" \
    --wait=true --timeout=30m
}

cleanup_approach_a
```

Only after every CFK custom resource in the lab namespace is gone, remove the
lab namespace from the operator's complete watch list. Preserve every other
currently watched namespace:

```bash
remove_lab_from_operator_scope() {
  test "$LAB_NS" = oauth-mtls-lab || return 1
  test "$CFK_NS" = cfk-system || return 1
  test -s "$PKI_ROOT/kube-context.id" || return 1
  test "$(kubectl config current-context)" = \
    "$(cat "$PKI_ROOT/kube-context.id")" || return 1

  test -z "$(kubectl get kafka,kraftcontroller -A -o json |
    jq -r --arg ns "$LAB_NS" \
      '.items[] | select(.metadata.namespace == $ns) | .metadata.name')" || \
    return 1

  installed_chart=$(helm list -n "$CFK_NS" -o json |
    jq -r --arg release "$CFK_RELEASE" \
      '.[] | select(.name == $release) | .chart') || return 1
  test "$installed_chart" = \
    "confluent-for-kubernetes-$CFK_CHART_VERSION" || return 1

  current_namespace_list=$(helm get values "$CFK_RELEASE" \
    -n "$CFK_NS" -o json |
    jq -c '.namespaceList // []') || return 1

  printf '%s' "$current_namespace_list" |
    jq -e --arg lab "$LAB_NS" 'index($lab) != null' || return 1

  updated_namespace_list=$(jq -cn \
    --argjson current "$current_namespace_list" \
    --arg lab "$LAB_NS" \
    '$current | map(select(. != $lab)) | unique') || return 1

  printf 'before=%s\nafter=%s\n' \
    "$current_namespace_list" "$updated_namespace_list"

  helm upgrade "$CFK_RELEASE" confluentinc/confluent-for-kubernetes \
    --namespace "$CFK_NS" \
    --version "$CFK_CHART_VERSION" \
    --reuse-values \
    --set namespaced=true \
    --set-json "namespaceList=$updated_namespace_list" \
    --atomic \
    --wait \
    --timeout 10m || return 1

  helm get values "$CFK_RELEASE" -n "$CFK_NS" -o json |
    jq -e --arg lab "$LAB_NS" \
      '(.namespaceList // []) | index($lab) == null'
}

remove_lab_from_operator_scope
```

Inspect retained or stuck storage rather than assuming it vanished:

```bash
kubectl get pv
kubectl get namespace "$LAB_NS"
```

Delete the off-cluster PKI only when it is no longer required for audit or
recovery. Its CA private key is not removed by Kubernetes cleanup.

### 15.2 Approach B

The safe dependency order is the reverse of installation:

1. stop producers/consumers using `9094`;
2. remove only the `oauth` custom listener, IdP volume/mount, three JVM
   truststore arguments, and one JWKS allowlist argument from the authoritative
   Kafka manifest;
3. server-dry-run and inspect `kubectl diff`;
4. apply the source manifest and wait for the complete controlled Kafka roll;
5. rerun the original Kafka/KRaft health gate;
6. delete `tls-kafka-oauth`, `idp-jvm-truststore`, and the optional additive
   NetworkPolicy from `$EXISTING_NS`;
7. delete `oauth-mtls-lab`.

Do not delete Keycloak first while the OAuth listener remains advertised.
Brokers may need its JWKS during startup, periodic refresh, or an unknown key
ID, and clients need its token endpoint for every token refresh.

The existing Kafka PVCs must retain the same UIDs/PVs after both the enabling
and rollback rolls. The listener change replaces Pods, not broker disks.

Run the rollback explicitly:

```bash
prepare_approach_b_rollback() {
  test -n "$LAB_NS" || return 1
  test "$LAB_NS" = oauth-mtls-lab || return 1
  test -n "$EXISTING_NS" || return 1
  test "$EXISTING_NS" != "$LAB_NS" || return 1
  test "$KAFKA_NAME" = kafka || return 1
  test -f "$EXISTING_KAFKA_MANIFEST" || return 1
  test -s "$PKI_ROOT/kube-context.id" || return 1
  test "$(kubectl config current-context)" = \
    "$(cat "$PKI_ROOT/kube-context.id")" || return 1

  kubectl -n "$EXISTING_NS" get \
    kafka "$KAFKA_NAME" -o wide || return 1
  kubectl -n "$EXISTING_NS" get pvc \
    -l type=kafka -o wide || return 1

  kubectl -n "$LAB_NS" delete pod oauth-client \
    --ignore-not-found --wait=true --timeout=5m
}

prepare_approach_b_rollback
```

Now edit `$EXISTING_KAFKA_MANIFEST` and remove exactly the fields added in
section 11.3. Do not remove the pre-existing internal/replication listeners or
their mTLS configuration. Validate and apply the edited source:

```bash
apply_approach_b_rollback() {
  test "$LAB_NS" = oauth-mtls-lab || return 1
  test -n "$EXISTING_NS" || return 1
  test "$EXISTING_NS" != "$LAB_NS" || return 1
  test "$KAFKA_NAME" = kafka || return 1
  test -f "$EXISTING_KAFKA_MANIFEST" || return 1
  test -s "$PKI_ROOT/kube-context.id" || return 1
  test "$(kubectl config current-context)" = \
    "$(cat "$PKI_ROOT/kube-context.id")" || return 1

  kubectl apply --dry-run=server \
    -f "$EXISTING_KAFKA_MANIFEST" || return 1

  if kubectl diff -f "$EXISTING_KAFKA_MANIFEST"
  then
    diff_status=0
  else
    diff_status=$?
  fi
  test "$diff_status" = 1 || {
    echo 'STOP: expected one reviewed rollback diff.' >&2
    return 1
  }

  printf 'Type REMOVE-oauth-listener to start the Kafka rollback roll: '
  IFS= read -r confirmation
  test "$confirmation" = REMOVE-oauth-listener || {
    echo 'Aborted.' >&2
    return 1
  }

  kubectl apply -f "$EXISTING_KAFKA_MANIFEST"
}

apply_approach_b_rollback
```

Run the complete StatefulSet partition/revision loop from section 11.3 again,
then rerun the environment's KRaft quorum, URP, and producer/consumer health
gate. Only after Kafka is healthy without the listener may its overlay Secrets
and policy be deleted:

```bash
remove_approach_b_overlay_secrets() {
  test "$LAB_NS" = oauth-mtls-lab || return 1
  test -n "$EXISTING_NS" || return 1
  test "$EXISTING_NS" != "$LAB_NS" || return 1
  test "$KAFKA_NAME" = kafka || return 1
  test -x "$EXISTING_HEALTH_GATE_SCRIPT" || return 1
  test -s "$PKI_ROOT/kube-context.id" || return 1
  test "$(kubectl config current-context)" = \
    "$(cat "$PKI_ROOT/kube-context.id")" || return 1

  kafka_json=$(kubectl -n "$EXISTING_NS" get \
    kafka "$KAFKA_NAME" -o json) || return 1

  printf '%s' "$kafka_json" | jq -e '
    ((.spec.listeners.custom // []) |
      all(.name != "oauth" and .port != 9094)) and
    ([.spec.mountedVolumes.volumes[]? |
      select(.name == "idp-jvm-truststore")] | length == 0) and
    ([.spec.mountedVolumes.volumeMounts[]? |
      select(.name == "idp-jvm-truststore" or
             .mountPath == "/mnt/idp-trust")] | length == 0) and
    ([.spec.configOverrides.jvm[]? |
      select(contains("/mnt/idp-trust") or
             contains("oauthbearer.allowed.urls="))] | length == 0)
  ' || {
    echo 'STOP: the Kafka CR still references the OAuth overlay.' >&2
    return 1
  }

  statefulset_json=$(kubectl -n "$EXISTING_NS" get \
    statefulset "$KAFKA_NAME" -o json) || return 1

  printf '%s' "$statefulset_json" | jq -e '
    (.status.readyReplicas // 0) == .spec.replicas and
    (.status.updatedReplicas // 0) == .spec.replicas and
    (.status.availableReplicas // 0) == .spec.replicas and
    .status.currentRevision == .status.updateRevision and
    ([.spec.template.spec.volumes[]? |
      select(.name == "idp-jvm-truststore")] | length == 0) and
    ([.spec.template.spec.containers[].volumeMounts[]? |
      select(.name == "idp-jvm-truststore" or
             .mountPath == "/mnt/idp-trust")] | length == 0)
  ' || {
    echo 'STOP: the final StatefulSet is not healthy or still mounts the overlay.' >&2
    return 1
  }

  kubectl -n "$EXISTING_NS" wait \
    --for=condition=Ready pod \
    -l app=kafka --timeout=10m || return 1

  "$EXISTING_HEALTH_GATE_SCRIPT" || {
    echo 'STOP: the environment-specific Kafka/KRaft health gate failed.' >&2
    return 1
  }

  if kubectl -n "$EXISTING_NS" get networkpolicy \
       allow-oauth-lab-to-kafka >/dev/null 2>&1
  then
    test "$(kubectl -n "$EXISTING_NS" get networkpolicy \
      allow-oauth-lab-to-kafka -o json |
      jq -r '.metadata.labels["app.kubernetes.io/managed-by"] // empty')" = \
      cfk-oauth-mtls-lab || {
      echo 'STOP: the NetworkPolicy is not owned by this lab.' >&2
      return 1
    }
  fi

  printf 'Type REMOVE-oauth-overlay to delete its Secrets and policy: '
  IFS= read -r confirmation
  test "$confirmation" = REMOVE-oauth-overlay || {
    echo 'Aborted.' >&2
    return 1
  }

  kubectl -n "$EXISTING_NS" delete secret \
    tls-kafka-oauth idp-jvm-truststore \
    --ignore-not-found || return 1

  kubectl -n "$EXISTING_NS" delete networkpolicy \
    allow-oauth-lab-to-kafka \
    --ignore-not-found || return 1

  kubectl -n "$EXISTING_NS" get pods -l app=kafka -o wide
  kubectl -n "$EXISTING_NS" get pvc -l type=kafka \
    -o custom-columns='PVC:.metadata.name,UID:.metadata.uid,PV:.spec.volumeName,STATUS:.status.phase'
}

remove_approach_b_overlay_secrets
```

Finally, confirm that the OAuth listener is absent, then type the destructive
confirmation. This removes the Keycloak realm/database PVC according to the
live StorageClass reclaim policy:

```bash
cleanup_approach_b_lab() {
  test -n "$LAB_NS" || return 1
  test "$LAB_NS" = oauth-mtls-lab || return 1
  test -n "$EXISTING_NS" || return 1
  test "$EXISTING_NS" != "$LAB_NS" || return 1
  test "$KAFKA_NAME" = kafka || return 1
  test -s "$PKI_ROOT/kube-context.id" || return 1
  test "$(kubectl config current-context)" = \
    "$(cat "$PKI_ROOT/kube-context.id")" || return 1

  if kubectl -n "$EXISTING_NS" get kafka "$KAFKA_NAME" -o json |
     jq -e '(.spec.listeners.custom // []) | any(.name == "oauth")' \
       >/dev/null
  then
    echo 'STOP: the Kafka OAuth listener is still configured.' >&2
    return 1
  fi

  printf 'Type DELETE-oauth-mtls-lab to destroy Keycloak and the lab: '
  IFS= read -r confirmation
  test "$confirmation" = DELETE-oauth-mtls-lab || {
    echo 'Aborted.' >&2
    return 1
  }

  kubectl delete namespace "$LAB_NS" \
    --wait=true --timeout=30m
}

cleanup_approach_b_lab
```

## 16. Production follow-up sequence

After this minimal lab is stable, scale one concern at a time:

1. use three KRaft controllers and at least three Kafka brokers across failure
   domains;
2. replace the embedded `dev-file` database and local cache with an external
   supported database, multiple Keycloak replicas, backups, and an HA cache
   design; continue using Keycloak's `start` mode and a stable canonical issuer
   hostname;
3. move CA signing keys to a controlled PKI/Vault/cert-manager workflow;
4. create one confidential OAuth client per workload rather than sharing
   `kafka-cli`;
5. add Schema Registry, then Connect, as OAuth clients to Kafka over TLS;
6. add inbound REST OAuth/HTTPS independently where supported;
7. add Kafka ACLs or Confluent RBAC and test deny cases;
8. add NetworkPolicies, audit logging, alerting, secret and signing-key
   rotation, IdP outage testing, and certificate-expiry monitoring;
9. evaluate client assertion only after upgrading to a compatible CP version.

## 17. Official references

- [CFK: Configure OAuth authentication for Kafka and KRaft](https://docs.confluent.io/operator/current/co-authenticate-kafka.html)
- [CFK: Configure custom TLS certificates](https://docs.confluent.io/operator/current/co-network-encryption.html)
- [CFK: Supported upgrades and security-setting constraints](https://docs.confluent.io/operator/current/co-plan.html)
- [Confluent Platform: Configure OAuth clients](https://docs.confluent.io/platform/current/security/authentication/sasl/oauthbearer/configure-clients.html)
- [Confluent Platform: Trust a private IdP CA](https://docs.confluent.io/platform/current/security/authentication/oauth-oidc/configure-truststore.html)
- [Confluent OAuth non-RBAC examples](https://github.com/confluentinc/confluent-kubernetes-examples/tree/master/security/oauth/kraft/nonRbac)
- [Confluent OAuth all-component non-RBAC examples](https://github.com/confluentinc/confluent-kubernetes-examples/tree/master/security/oauth/oauth_allCP_nonRBAC)
- [Keycloak container guide](https://www.keycloak.org/server/containers)
- [Keycloak TLS guide](https://www.keycloak.org/server/enabletls)
- [Keycloak realm import/export guide](https://www.keycloak.org/server/importExport)
- [Keycloak Kubernetes getting-started guide](https://www.keycloak.org/getting-started/getting-started-kube)
- [OAuth 2.0 client credentials grant, RFC 6749 section 4.4](https://datatracker.ietf.org/doc/html/rfc6749#section-4.4)

Keycloak itself is not a Confluent-supported component. It is one compatible
OIDC/OAuth provider used for this learning lab. A later IdP can replace it if
it supplies signed JWT access tokens and an equivalent issuer, JWKS, audience,
principal-claim, group-claim, token-endpoint, and HTTPS trust contract.
