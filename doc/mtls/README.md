# Local mTLS lab with KeyStore Explorer

This lab builds a small mutual TLS environment on a local machine. KeyStore Explorer is used to create and inspect the certificate material, while OpenSSL and `curl` are used to prove that both the client and server authenticate each other.

The lab deliberately separates the three identities into different PKCS#12 keystores:

| Keystore | Role | Private material it contains |
|---|---|---|
| `ca.p12` | Local certificate authority | CA private key |
| `server.p12` | Local TLS server | `localhost` server private key |
| `client.p12` | Local TLS client | `demo-client` private key |

This separation models a real PKI workflow:

```text
Server creates key + CSR ──► CA signs CSR ──► Server imports signed reply
Client creates key + CSR ──► CA signs CSR ──► Client imports signed reply
```

The CA receives CSRs containing public information. The server and client private keys never need to leave their respective keystores.

![mTLS certificate lifecycle and runtime handshake](./mtls-communication-fundamentals.png)

The editable diagram source is [mtls-communication-fundamentals.drawio](./mtls-communication-fundamentals.drawio).

## Learning objectives

By the end of the lab, you will be able to:

- Explain the difference between a CA, a server identity, and a client identity.
- Create a local root CA.
- Generate independent server and client key pairs.
- Generate and sign certificate signing requests.
- Configure the correct X.509 extensions for each certificate role.
- Verify the certificate chains and TLS purposes.
- Complete a successful mutual TLS handshake.
- Perform negative tests for missing trust, missing client identity, and an incorrect hostname.
- Relate the local test to Kafka and other Confluent Platform components.

## Lab boundary and safety

This is a disposable learning lab, not a production PKI design.

- Create the files outside the Git repository.
- Use lab-only passwords.
- Never commit `.key`, `.p12`, `.jks`, or unprotected private-key files.
- Never distribute `ca.p12`; only the public `root-ca.crt` trust anchor is distributed.
- The unencrypted PEM keys used by the OpenSSL demonstration are for this local lab only.
- In production, use an approved enterprise or managed CA, protected secret storage, certificate renewal, revocation, auditing, and access controls.

## What each file means

The finished lab will contain:

```text
~/mtls-kse-lab/
├── ca.p12
├── root-ca.crt
├── server.p12
├── server.csr
├── server-reply.p7r
├── server.crt
├── server.key
├── client.p12
├── client.csr
├── client-reply.p7r
├── client.crt
└── client.key
```

| File | Secret? | Purpose |
|---|---:|---|
| `ca.p12` | Yes | CA certificate and CA private key |
| `root-ca.crt` | No | Public trust anchor shared with the client and server |
| `server.p12` | Yes | Server private key and signed certificate chain |
| `server.csr` | No | Server certificate-signing request |
| `server-reply.p7r` | No | CA-signed reply imported into `server.p12` |
| `server.crt` | No | Server public certificate used by the test server |
| `server.key` | Yes | Server private key used by the test server |
| `client.p12` | Yes | Client private key and signed certificate chain |
| `client.csr` | No | Client certificate-signing request |
| `client-reply.p7r` | No | CA-signed reply imported into `client.p12` |
| `client.crt` | No | Client public certificate presented during mTLS |
| `client.key` | Yes | Client private key used to prove its identity |

Create the lab directory:

```bash
mkdir -p ~/mtls-kse-lab
cd ~/mtls-kse-lab

openssl version
```

## Why certificate extensions are required

A certificate subject answers:

```text
Who owns this public key?
```

For example:

```text
CN=demo-client,OU=Students,O=Local mTLS Lab
```

Certificate extensions answer:

```text
What is this certificate allowed to do?
For which hostname is it valid?
Is it a CA or an end-entity certificate?
Which issuer key signed it?
```

A certificate being self-signed does not automatically make it a valid CA. A CA certificate needs `Basic Constraints: CA=true` and the `Key Cert Sign` key usage.

Extensions are signed into the certificate. Changing them later requires issuing a new certificate.

### Extension matrix

Use this matrix as the source of truth for the lab:

| Extension | Root CA | TLS server | TLS client |
|---|---|---|---|
| Basic Constraints | `CA=true`, path length `0` | `CA=false` | `CA=false` |
| Basic Constraints critical? | Yes | Yes | Yes |
| Key Usage | `Key Cert Sign`, `CRL Sign` | `Digital Signature`, `Key Encipherment` | `Digital Signature` |
| Key Usage critical? | Yes | Yes | Yes |
| Extended Key Usage | None | `TLS Web Server Authentication` / `serverAuth` | `TLS Web Client Authentication` / `clientAuth` |
| EKU critical? | Not applicable | No | No |
| Subject Alternative Name | None | DNS `localhost`, IP `127.0.0.1` | Not required for this lab |
| SAN critical? | Not applicable | No | Not applicable |
| Subject Key Identifier | Include | Include or let KSE generate it | Include or let KSE generate it |
| Authority Key Identifier | Include | Include or let KSE generate it | Include or let KSE generate it |
| SKI/AKI critical? | No | No | No |

Important distinctions:

- Path length `0` does not limit the number of server or client certificates the root can sign.
- Path length `0` prevents this root from creating a subordinate intermediate CA.
- `serverAuth` makes a certificate suitable for a TLS server.
- `clientAuth` makes a certificate suitable for a TLS client.
- The server SAN is what permits clients to connect using `localhost` or `127.0.0.1`.
- The root CA is not a TLS server or client, so it does not need EKU or SAN.

### What “critical” means

A critical extension tells certificate-verification software:

```text
You must understand and enforce this extension, or reject the certificate.
```

For this lab:

- Basic Constraints and Key Usage are critical.
- EKU, SAN, SKI, and AKI are non-critical.

### KeyStore Explorer extension buttons

In the **Add Certificate Extensions** window:

| Control | Purpose |
|---|---|
| Green plus | Add a new extension type |
| Pencil | Edit the selected extension |
| Blue/red pin button | Toggle whether the selected extension is critical |
| Red minus | Remove the selected extension |
| Red pin beside a row | The extension is critical |
| Green pin beside a row | The extension is non-critical |

If a dialog called **Custom Extension** asks for an Object ID and raw value, click **Cancel**. That dialog means the custom extension type was selected. This lab does not require a custom OID.

## Stage 1: Create the local root CA

### 1.1 Create the CA keystore

In KeyStore Explorer:

1. Select **File → New**.
2. Choose **PKCS #12**.
3. Select **Tools → Generate Key Pair**.
4. Choose:

   ```text
   Algorithm: RSA
   Key size: 3072
   ```

5. In **Generate Key Pair Certificate**, choose:

   ```text
   Version: Version 3
   Signature algorithm: SHA-256 with RSA
   Validity: 365 days or longer
   Name: CN=Demo Root CA,OU=Local mTLS Lab,O=ViralTest
   ```

Do not leave the validity at the KSE default of one day. The CA must remain valid for longer than the server and client certificates it signs.

### 1.2 Add the root CA extensions

Click **Add Extensions** and configure:

```text
Basic Constraints:
  Critical: Yes
  Subject is a CA: checked
  Path Length Constraint: 0

Key Usage:
  Critical: Yes
  Key Cert Sign: checked
  CRL Sign: checked

Subject Key Identifier:
  Critical: No
  Use the generated/default value

Authority Key Identifier:
  Critical: No
  Use the generated/default value
```

Do not add:

```text
Extended Key Usage
Subject Alternative Name
Digital Signature
Key Encipherment
```

After confirming the extensions:

1. Click **OK** in the extension window.
2. Verify the certificate period.
3. Click **OK** to generate the key pair.
4. Use the alias:

   ```text
   demo-root-ca
   ```

5. Set a lab-only entry password.
6. Save the keystore as:

   ```text
   ~/mtls-kse-lab/ca.p12
   ```

### 1.3 Inspect the root CA

Double-click `demo-root-ca` and confirm:

```text
Subject: Demo Root CA
Issuer: Demo Root CA
Basic Constraints: CA=true
Key Usage: Certificate Signing, CRL Signing
```

The matching subject and issuer indicate that this root is self-signed. The CA extensions are what authorize it to issue certificates.

### 1.4 Export the public root certificate

1. Right-click `demo-root-ca`.
2. Select **Export → Export Certificate Chain**.
3. Choose:

   ```text
   Export length: Head Only
   Format: X.509
   PEM: enabled
   ```

4. Save it as:

   ```text
   ~/mtls-kse-lab/root-ca.crt
   ```

Do not export or distribute the CA private key.

## Stage 2: Create and sign the server identity

### 2.1 Create the server keystore and key pair

1. Select **File → New → PKCS #12**.
2. Select **Tools → Generate Key Pair**.
3. Choose:

   ```text
   Algorithm: RSA
   Key size: 3072
   Certificate version: Version 3
   Signature algorithm: SHA-256 with RSA
   Name: CN=localhost,OU=Local mTLS Lab,O=ViralTest
   Alias: server
   ```

4. Save the keystore as:

   ```text
   ~/mtls-kse-lab/server.p12
   ```

KSE initially creates a self-signed placeholder certificate because a key-pair entry must have an associated certificate. That placeholder is not the final server identity. Importing the CA reply later replaces the placeholder certificate while retaining the original server private key.

### 2.2 Generate the server CSR

1. Right-click the `server` key-pair entry.
2. Select **Generate CSR**.
3. Choose:

   ```text
   Format: PKCS #10
   Signature algorithm: SHA-256 with RSA
   Output: ~/mtls-kse-lab/server.csr
   ```

The important final extensions will be applied by the CA while signing. If KSE offers to include requested extensions in the CSR, remember that they are only requests—the CA controls what appears in the issued certificate.

### 2.3 Sign the server CSR with the CA

Switch to the `ca.p12` tab:

1. Right-click `demo-root-ca`.
2. Select **Sign → Sign CSR**.
3. Select:

   ```text
   ~/mtls-kse-lab/server.csr
   ```

4. Configure:

   ```text
   Certificate version: Version 3
   Signature algorithm: SHA-256 with RSA
   Validity: 90 days
   Serial number: unique value such as 1001
   CA reply: ~/mtls-kse-lab/server-reply.p7r
   ```

5. Click **Add Extensions** and add:

   ```text
   Basic Constraints:
     Critical: Yes
     Subject is a CA: unchecked

   Key Usage:
     Critical: Yes
     Digital Signature: checked
     Key Encipherment: checked

   Extended Key Usage:
     Critical: No
     TLS Web Server Authentication / serverAuth: checked

   Subject Alternative Name:
     Critical: No
     DNS Name: localhost
     IP Address: 127.0.0.1
   ```

Do not add `Key Cert Sign`, `CRL Sign`, or `clientAuth` to the server certificate.

The CA is making these assertions:

```text
CA=false                This server cannot issue certificates
Digital Signature       It can prove possession of its private key
Key Encipherment        RSA/TLS compatibility
serverAuth              It may act as a TLS server
SAN=localhost           It is valid when contacted as localhost
SAN=127.0.0.1           It is valid when contacted by this IP
```

Complete the signing operation and save `server-reply.p7r`.

### 2.4 Import the root trust and CA reply

Switch to the `server.p12` tab:

1. Select **Tools → Import Trusted Certificate**.
2. Import:

   ```text
   root-ca.crt
   ```

3. Right-click the original `server` key-pair entry.
4. Select **Import CA Reply**.
5. Import:

   ```text
   server-reply.p7r
   ```

6. Save `server.p12`.

Double-click `server` and verify that its certificate chain is:

```text
CN=localhost
└── CN=Demo Root CA
```

Also verify:

```text
Issuer: Demo Root CA
Extended Key Usage: TLS Web Server Authentication
SAN: DNS=localhost, IP=127.0.0.1
```

## Stage 3: Create and sign the client identity

### 3.1 Create the client keystore and key pair

Create a third PKCS#12 keystore:

```text
Algorithm: RSA
Key size: 3072
Certificate version: Version 3
Signature algorithm: SHA-256 with RSA
Name: CN=demo-client,OU=Students,O=Local mTLS Lab
Alias: client
Keystore: ~/mtls-kse-lab/client.p12
```

As with the server, the initial self-signed certificate is only a placeholder.

### 3.2 Generate the client CSR

Right-click the `client` key-pair entry and select **Generate CSR**:

```text
Format: PKCS #10
Signature algorithm: SHA-256 with RSA
Output: ~/mtls-kse-lab/client.csr
```

### 3.3 Sign the client CSR with the CA

Switch to `ca.p12`:

1. Right-click `demo-root-ca`.
2. Select **Sign → Sign CSR**.
3. Select `client.csr`.
4. Configure:

   ```text
   Certificate version: Version 3
   Signature algorithm: SHA-256 with RSA
   Validity: 90 days
   Serial number: unique value such as 1002
   CA reply: ~/mtls-kse-lab/client-reply.p7r
   ```

5. Add these extensions:

   ```text
   Basic Constraints:
     Critical: Yes
     Subject is a CA: unchecked

   Key Usage:
     Critical: Yes
     Digital Signature: checked

   Extended Key Usage:
     Critical: No
     TLS Web Client Authentication / clientAuth: checked
   ```

A SAN is not required for this basic client certificate. The test server identifies the client from its certificate subject, `CN=demo-client`.

Do not add:

```text
Key Cert Sign
CRL Sign
serverAuth
```

### 3.4 Import the root trust and client reply

Switch to `client.p12`:

1. Import `root-ca.crt` using **Tools → Import Trusted Certificate**.
2. Right-click the original `client` key-pair entry.
3. Select **Import CA Reply**.
4. Import `client-reply.p7r`.
5. Save `client.p12`.

Verify the chain:

```text
CN=demo-client
└── CN=Demo Root CA
```

Verify that the final client certificate contains:

```text
Basic Constraints: CA=false
Key Usage: Digital Signature
Extended Key Usage: TLS Web Client Authentication
```

## Stage 4: Export the server and client PEM files

OpenSSL will use PEM files for this lab.

### 4.1 Export the server certificate

From the `server` entry:

1. Select **Export → Export Certificate Chain**.
2. Choose:

   ```text
   Export length: Head Only
   Format: X.509
   PEM: enabled
   ```

3. Save as:

   ```text
   ~/mtls-kse-lab/server.crt
   ```

### 4.2 Export the server private key

From the `server` entry:

1. Select **Export → Export Private Key**.
2. Select **OpenSSL**.
3. Select PEM output.
4. For this disposable lab only, export it unencrypted.
5. Save as:

   ```text
   ~/mtls-kse-lab/server.key
   ```

### 4.3 Export the client files

Repeat the same operations from the `client` entry:

```text
Head-only X.509 PEM certificate: ~/mtls-kse-lab/client.crt
OpenSSL PEM private key:         ~/mtls-kse-lab/client.key
```

Protect the private material:

```bash
cd ~/mtls-kse-lab

chmod 600 ca.p12 server.p12 client.p12 server.key client.key
```

## Stage 5: Inspect and validate the certificates

### 5.1 Inspect the root CA

```bash
openssl x509 \
  -in root-ca.crt \
  -noout \
  -subject \
  -issuer \
  -serial \
  -dates
```

The root subject and issuer should be the same.

### 5.2 Inspect the server certificate

```bash
openssl x509 \
  -in server.crt \
  -noout \
  -subject \
  -issuer \
  -serial \
  -dates \
  -ext subjectAltName
```

Expected SAN values:

```text
DNS:localhost
IP Address:127.0.0.1
```

### 5.3 Inspect the client certificate

```bash
openssl x509 \
  -in client.crt \
  -noout \
  -subject \
  -issuer \
  -serial \
  -dates \
  -ext extendedKeyUsage
```

Expected EKU:

```text
TLS Web Client Authentication
```

If the local OpenSSL build does not support `-ext`, use:

```bash
openssl x509 -in server.crt -noout -text
openssl x509 -in client.crt -noout -text
```

### 5.4 Validate the chain and intended purpose

Validate the server as a TLS server:

```bash
openssl verify \
  -CAfile root-ca.crt \
  -purpose sslserver \
  server.crt
```

Expected:

```text
server.crt: OK
```

Validate the client as a TLS client:

```bash
openssl verify \
  -CAfile root-ca.crt \
  -purpose sslclient \
  client.crt
```

Expected:

```text
client.crt: OK
```

Do not start the runtime test until both commands return `OK`.

## Stage 6: Run the successful mTLS test

### 6.1 Start the local TLS server

Open terminal 1:

```bash
cd ~/mtls-kse-lab

openssl s_server \
  -accept 127.0.0.1:8443 \
  -cert server.crt \
  -key server.key \
  -CAfile root-ca.crt \
  -Verify 1 \
  -verify_return_error \
  -www \
  -state
```

What the important options mean:

| Option | Meaning |
|---|---|
| `-cert server.crt` | Identity the server presents |
| `-key server.key` | Server proof of private-key possession |
| `-CAfile root-ca.crt` | CA trusted for validating client certificates |
| `-Verify 1` | Require the client to provide a certificate |
| `-verify_return_error` | Stop the handshake when client validation fails |
| `-www` | Return a simple OpenSSL test page |

The uppercase `V` in `-Verify` matters. Lowercase `-verify` requests a client certificate but does not make one mandatory.

### 6.2 Connect using the trusted client

Open terminal 2:

```bash
cd ~/mtls-kse-lab

curl -v \
  --noproxy '*' \
  --resolve localhost:8443:127.0.0.1 \
  --cacert root-ca.crt \
  --cert client.crt \
  --key client.key \
  https://localhost:8443/
```

This performs both sides of authentication:

```text
Client validates server.crt using root-ca.crt
Server validates client.crt using root-ca.crt
Client proves possession of client.key
Server proves possession of server.key
```

Successful evidence includes:

- The client accepts the server certificate.
- The hostname `localhost` matches the server SAN.
- The server accepts the client certificate.
- The OpenSSL test page is returned.
- The server terminal displays the client certificate information.

### 6.3 Inspect the handshake using OpenSSL

```bash
printf 'GET / HTTP/1.0\r\n\r\n' |
openssl s_client \
  -connect 127.0.0.1:8443 \
  -servername localhost \
  -verify_hostname localhost \
  -CAfile root-ca.crt \
  -cert client.crt \
  -key client.key \
  -verify_return_error
```

Look for:

```text
Verify return code: 0 (ok)
```

If the macOS OpenSSL/LibreSSL build does not support `-verify_hostname`, use the preceding `curl` test for hostname validation.

## Stage 7: Run negative tests

Negative tests prove that the successful result was not a false positive.

Keep the server from Stage 6 running.

### Test A: No client certificate

```bash
curl -v \
  --noproxy '*' \
  --resolve localhost:8443:127.0.0.1 \
  --cacert root-ca.crt \
  https://localhost:8443/
```

Expected result:

```text
TLS handshake failure
certificate required
handshake failure
```

The exact message depends on the TLS version and local `curl` backend. The important result is that the server refuses the connection.

What this proves:

```text
The server requires mutual authentication, not server-only TLS.
```

### Test B: Client does not trust the server CA

```bash
curl -v \
  --noproxy '*' \
  --resolve localhost:8443:127.0.0.1 \
  --cert client.crt \
  --key client.key \
  https://localhost:8443/
```

Expected result:

```text
unknown CA
self-signed certificate in certificate chain
unable to get local issuer certificate
```

What this proves:

```text
Presenting a valid client certificate does not bypass server verification.
```

### Test C: Server hostname does not match

```bash
curl -v \
  --noproxy '*' \
  --resolve wronghost:8443:127.0.0.1 \
  --cacert root-ca.crt \
  --cert client.crt \
  --key client.key \
  https://wronghost:8443/
```

Expected result:

```text
hostname does not match certificate
no alternative certificate subject name matches
```

What this proves:

```text
Trusting the CA is insufficient; the requested hostname must also match the server SAN.
```

### Optional test D: Client signed by an untrusted CA

For a stronger server-side negative test:

1. Create a second root CA such as `rogue-ca.p12`.
2. Create and sign `rogue-client.crt`.
3. Present the rogue client certificate to the original server.
4. Keep the server configured to trust only `root-ca.crt`.

Expected result:

```text
The server rejects the rogue client certificate chain.
```

This proves that the server does not accept every certificate. It accepts only client identities chaining to an explicitly trusted CA.

## What happens during the mTLS handshake

The successful runtime sequence is:

```text
1. Client opens a TCP connection.
2. Server presents server.crt.
3. Client validates:
   - trusted CA chain
   - certificate dates
   - serverAuth EKU
   - localhost SAN
4. Server requests a client certificate.
5. Client presents client.crt.
6. Server validates:
   - trusted CA chain
   - certificate dates
   - clientAuth EKU
7. Each side proves possession of its private key.
8. Both derive temporary TLS session keys.
9. Application traffic becomes encrypted and integrity protected.
```

Private keys are never transmitted over the connection.

## Authentication is not authorization

This lab proves:

```text
CN=demo-client owns the client private key
and its certificate was signed by a trusted CA.
```

It does not decide what `demo-client` may do after connecting.

With Kafka, the next stages would be:

```text
Certificate subject
    ↓
Principal mapping
    ↓
User:demo-client
    ↓
Kafka ACL or Confluent RBAC check
    ↓
ALLOW or DENY
```

mTLS authenticates the identity. Kafka ACLs or Confluent RBAC authorize operations on topics, consumer groups, cluster resources, and other objects.

## Mapping the local lab to CFK

| Local lab object | CFK/Confluent Platform equivalent |
|---|---|
| OpenSSL `s_server` | Kafka broker TLS listener or another secured CP REST endpoint |
| `server.crt` and `server.key` | Server identity mounted from a Kubernetes Secret |
| `curl` or `s_client` | Connect, Schema Registry, Control Center, producer, consumer, or another client |
| `client.crt` and `client.key` | Client identity mounted from a Kubernetes Secret |
| `root-ca.crt` on the client | Trust used to validate the Kafka broker |
| `root-ca.crt` on the server | Trust used to validate client certificates |
| `CN=demo-client` | Certificate identity that can be mapped to a Kafka principal |
| OpenSSL `-Verify 1` | Server listener requiring client authentication |

In a CFK Kafka connection:

```text
Connect / Schema Registry / Control Center = TLS client
Kafka broker listener                    = TLS server
```

For the KRaft control-plane connection:

```text
Kafka broker             = TLS client
KRaft controller listener = TLS server
```

Client and server are roles for a particular connection. A component may be a client for one connection and a server for another.

## Troubleshooting

### “Custom Extension” dialog appeared

Cause:

```text
The green plus button was used while Custom Extension was selected.
```

Solution:

1. Click **Cancel**.
2. Select the existing extension.
3. Use the pencil to edit it.
4. Use the pin button only to toggle criticality.

Do not manually enter an Object ID for this lab.

### CA reply cannot be imported

Check:

- `root-ca.crt` was first imported as a trusted certificate.
- The reply is being imported into the original key-pair entry that created the CSR.
- The reply corresponds to the correct CSR.
- The certificate issuer is `Demo Root CA`.
- The leaf validity does not extend beyond the CA validity.

Importing a CA reply updates the certificate chain on the existing key pair. It does not create a new private key.

### `unable to get local issuer certificate`

Check:

```bash
openssl x509 -in server.crt -noout -issuer
openssl x509 -in client.crt -noout -issuer
openssl x509 -in root-ca.crt -noout -subject
```

The server/client issuer should match the root CA subject.

### `unsupported certificate purpose`

Likely causes:

- The server is missing `serverAuth`.
- The client is missing `clientAuth`.
- Server and client certificates were accidentally swapped.
- A leaf certificate incorrectly contains CA-only key usages.

### Hostname verification fails

The server certificate must contain:

```text
DNS:localhost
IP Address:127.0.0.1
```

The CN alone is not sufficient for modern hostname verification.

### Private key does not match the certificate

Compare the public-key hashes.

For the server:

```bash
openssl x509 \
  -in server.crt \
  -pubkey \
  -noout |
openssl pkey \
  -pubin \
  -outform DER |
openssl sha256

openssl pkey \
  -in server.key \
  -pubout \
  -outform DER |
openssl sha256
```

The two SHA-256 values must match.

Repeat with `client.crt` and `client.key` for the client identity.

### Port 8443 is already in use

```bash
lsof -nP \
  -iTCP:8443 \
  -sTCP:LISTEN
```

Stop the existing process or use another local port consistently in both server and client commands.

### Server accepts a connection without a client certificate

Confirm that the server command uses:

```text
-Verify 1
```

The uppercase `V` makes the client certificate mandatory.

## Completion checklist

- [ ] `ca.p12` contains a root CA with `CA=true`.
- [ ] Root Key Usage contains only `Key Cert Sign` and `CRL Sign`.
- [ ] `root-ca.crt` contains no private key.
- [ ] `server.p12` contains the CA-signed server chain.
- [ ] The server certificate has `serverAuth`.
- [ ] The server certificate SAN contains `localhost` and `127.0.0.1`.
- [ ] `client.p12` contains the CA-signed client chain.
- [ ] The client certificate has `clientAuth`.
- [ ] Server and client purpose validation return `OK`.
- [ ] The positive mTLS connection succeeds.
- [ ] The no-client-certificate test fails.
- [ ] The missing-CA test fails.
- [ ] The wrong-hostname test fails.
- [ ] Private keys have not been added to Git.

## References

- [KeyStore Explorer: Key Pairs](https://keystore-explorer.org/doc/5.5/keyPairs.html)
- [KeyStore Explorer: Digital Signing](https://keystore-explorer.org/doc/5.5/digitalSigning.html)
- [KeyStore Explorer: Certificate Extensions](https://keystore-explorer.org/doc/5.5/certificateExtensions.html)
- [KeyStore Explorer: Trusted Certificates](https://keystore-explorer.org/doc/5.4/trustedCertificates.html)
- [OpenSSL `s_server`](https://docs.openssl.org/3.6/man1/openssl-s_server/)
- [OpenSSL `s_client`](https://docs.openssl.org/3.0/man1/openssl-s_client/)
