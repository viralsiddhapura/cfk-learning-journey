# mTLS certificate material

The scripts in this directory create and validate user-provided certificates,
publish the validated PEM files as Kubernetes Secrets, verify live mTLS, and
observe certificate rotation.

Generated PKI material defaults to:

```text
~/.cfk-pki/production-mtls/
```

It is intentionally outside the repository. The scripts reject a `PKI_ROOT`
inside Git and require OpenSSL 3 or newer.

Each CFK component Secret contains:

- `fullchain.pem`: component leaf certificate;
- `privkey.pem`: matching component private key;
- `cacerts.pem`: trusted lab CA certificate.

The standalone `tls-kafka-admin` Secret additionally contains a PKCS#12
keystore, truststore, and Kafka client property files used by `mtls-client`.

Normal leaf rotation keeps the CA unchanged. CA rotation is a separate trust
migration and is deliberately blocked by `publish-secret.sh`.

Follow the ordered commands in
[the mTLS deployment runbook](../06-runbooks/USER-PROVIDED-MTLS-2-DAY-LAB.md).
For listener behavior and certificate failure cases, use the
[Kafka and KRaft mTLS test matrix](../06-runbooks/MTLS-TEST-MATRIX.md).
