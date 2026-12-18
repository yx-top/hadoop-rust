# Hadoop IPC transport

The compatibility API `Client::connect` / `serve_connection` speaks Hadoop IPC
v9 SIMPLE directly. SIMPLE usernames are claims and must be restricted to a
trusted isolated network.

`Client::connect_tls` / `tls::serve_tls_connection` use native TLS 1.3 with
rustls and ring, verifying both certificate chains, validity, and server name.
The listener also requires an explicit SHA-256 leaf-certificate allowlist. The
authenticated principal must exactly match the inner SIMPLE effective user;
proxy `real_user` is rejected. A CA-issued certificate alone cannot choose
`root`, `hdfs`, or another principal. TLS supplies confidentiality, authenticated
records, and replay protection. No plaintext fallback or TLS 0-RTT is enabled.

`tls::ServerIdentity::from_dir` reads `ca.pem`, `cert.pem`, `key.pem`, and
`principals`. `ClientIdentity::from_dir(directory, server_name)` reads the first
three files. `cert.pem` may include the leaf followed by intermediate certificates.
`key.pem` accepts PEM PKCS#8, PKCS#1, or SEC1 private keys supported by rustls.
Private keys must be protected by host filesystem permissions.

The `principals` format is one `SHA256_HEX USER` pair per line. Blank lines and
lines beginning with `#` are ignored. Duplicate fingerprints fail closed. Obtain
the fingerprint with:

```sh
openssl x509 -in client-cert.pem -outform DER | openssl dgst -sha256
```

Certificate revocation lists and hot reload are not implemented: remove a
compromised fingerprint and restart listeners; use short-lived certificates.
This is a native deployment transport, not Hadoop Java SASL/Kerberos or Hadoop
DataTransfer SASL. Java clients need a separately managed compatible endpoint;
the TLS-only listener never detects or accepts legacy plaintext.

Linux builds require a C compiler for ring; musl cross builds require a matching
musl compiler (`CC_x86_64_unknown_linux_musl=x86_64-linux-musl-gcc`) or equivalent
configured Zig toolchain. OpenSSL is not a runtime or build dependency; the
optional `tools/tls-e2e.sh` uses its CLI only to generate temporary test certificates.
Checked-in `tests/fixtures` keys are public test data and must never be deployed.
