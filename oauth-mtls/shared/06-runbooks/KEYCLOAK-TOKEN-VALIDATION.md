# Validate Keycloak tokens and claims

This validates token issuance before Kafka is involved. Keep the Keycloak
port-forward from `DEPLOY-KEYCLOAK.md` running.

## 1. Variables

```bash
export LAB_NS=oauth-mtls-lab
export PKI_ROOT="$HOME/.cfk-pki/$LAB_NS"
export KEYCLOAK_HOST=keycloak.oauth-mtls-lab.svc.cluster.local
export OAUTH_ISSUER="https://$KEYCLOAK_HOST:8443/realms/cfk-oauth"
export TOKEN_URL="$OAUTH_ISSUER/protocol/openid-connect/token"
export JWKS_URL="$OAUTH_ISSUER/protocol/openid-connect/certs"
```

## 2. Request a token without printing it

The function uses `rc`, not `status`; `status` is a read-only special variable
in zsh.

```bash
request_token_from_secret() {
  local secret_name="$1"
  local client_id client_secret response rc

  client_id=$(kubectl -n "$LAB_NS" get secret "$secret_name" \
    -o go-template='{{index .data "clientId" | base64decode}}') || return 1
  client_secret=$(kubectl -n "$LAB_NS" get secret "$secret_name" \
    -o go-template='{{index .data "clientSecret" | base64decode}}') || return 1

  response=$(curl --fail-with-body --silent --show-error \
    --cacert "$PKI_ROOT/ca/ca.pem" \
    --resolve "$KEYCLOAK_HOST:8443:127.0.0.1" \
    --user "$client_id:$client_secret" \
    --header 'Content-Type: application/x-www-form-urlencoded' \
    --data 'grant_type=client_credentials' \
    "$TOKEN_URL")
  rc=$?
  unset client_secret

  test "$rc" -eq 0 || return "$rc"
  printf '%s' "$response"
}

if TOKEN_RESPONSE=$(request_token_from_secret oauth-kafka-cli)
then
  printf '%s' "$TOKEN_RESPONSE" | jq '{
    token_type,
    expires_in,
    scope,
    access_token_length: (.access_token | length)
  }'
else
  TOKEN_RESPONSE=
  echo 'Token request failed; stop before decoding claims.' >&2
  false
fi
```

Expected: `Bearer`, a positive expiry, and a non-zero token length.

## 3. Decode selected claims

Decoding is inspection, not signature verification. Kafka verifies the JWT
signature against Keycloak's JWKS.

```bash
ACCESS_TOKEN=$(printf '%s' "$TOKEN_RESPONSE" | jq -er '.access_token')

base64url_decode() {
  local value="$1"
  value="${value//-/+}"
  value="${value//_/\/}"
  case $((${#value} % 4)) in
    2) value="${value}==" ;;
    3) value="${value}=" ;;
    1) echo 'Invalid Base64URL value' >&2; return 1 ;;
  esac
  printf '%s' "$value" | openssl base64 -d -A
}

IFS='.' read -r JWT_HEADER_B64 JWT_PAYLOAD_B64 JWT_SIGNATURE_B64 \
  <<< "$ACCESS_TOKEN"
JWT_HEADER=$(base64url_decode "$JWT_HEADER_B64")
JWT_CLAIMS=$(base64url_decode "$JWT_PAYLOAD_B64")

printf '%s' "$JWT_HEADER" | jq '{alg,typ,kid}'
printf '%s' "$JWT_CLAIMS" | jq \
  '{iss,aud,sub,azp,client_id,groups,iat,exp,jti}'
```

Expected claims:

- `iss` is the exact HTTPS realm issuer;
- `aud` contains `kafka`;
- `azp` is `kafka-cli`;
- `groups` contains `oauth-lab`;
- `exp` is later than the current time.

The Kafka listener uses `subClaimName: azp`, so the authenticated Kafka
principal is `kafka-cli`, not the UUID normally found in `sub`.

## 4. Check that the JWT key is published

```bash
JWKS=$(curl --fail --silent --show-error \
  --cacert "$PKI_ROOT/ca/ca.pem" \
  --resolve "$KEYCLOAK_HOST:8443:127.0.0.1" \
  "$JWKS_URL")
JWT_KID=$(printf '%s' "$JWT_HEADER" | jq -r '.kid')

printf '%s' "$JWKS" | jq --arg kid "$JWT_KID" \
  '.keys[] | select(.kid == $kid) | {kid,kty,alg,use}'
```

Finding the `kid` proves the public verification key is published; it does not
by itself verify the signature.

## 5. Negative token-issuance test

```bash
http_code=$(curl --silent --show-error \
  --output /tmp/keycloak-invalid-client.json \
  --write-out '%{http_code}' \
  --cacert "$PKI_ROOT/ca/ca.pem" \
  --resolve "$KEYCLOAK_HOST:8443:127.0.0.1" \
  --user 'kafka-cli:definitely-wrong' \
  --data 'grant_type=client_credentials' \
  "$TOKEN_URL")

echo "httpCode=$http_code"
jq . /tmp/keycloak-invalid-client.json
rm -f /tmp/keycloak-invalid-client.json
test "$http_code" = 401
```

Clean the shell copy of the token:

```bash
unset ACCESS_TOKEN TOKEN_RESPONSE JWT_HEADER JWT_CLAIMS JWKS
```
