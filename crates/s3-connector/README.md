# Native S3 connector

`hadoop-s3-connector` is a Rust-only path-style S3-compatible client. It supports
HEAD, conditional GET, single conditional PUT, and ListObjectsV2 pagination.
SigV4 uses SHA256 and ring's HMAC-SHA256. Credentials are explicitly supplied;
there is no metadata service, profile discovery, JVM, proxy, redirect, or remote
process dependency.

```
set AWS_ACCESS_KEY_ID=example
set AWS_SECRET_ACCESS_KEY=example-secret
hdfs-s3 --endpoint https://object-store.example --region us-east-1 head s3://bucket/key
hdfs-s3 --endpoint https://object-store.example list s3://bucket/prefix/
hdfs-s3 --endpoint https://object-store.example put local-file s3://bucket/key
hdfs-s3 --endpoint https://object-store.example get s3://bucket/key local-file
hdfs-s3 --endpoint https://object-store.example cp hdfs://127.0.0.1:9000/source s3://bucket/key
hdfs-s3 --endpoint https://object-store.example cp s3://bucket/key hdfs://127.0.0.1:9000/destination
```

`AWS_SESSION_TOKEN` is optional. Do not put credentials in the endpoint. The
endpoint must be an HTTPS origin, with no path, credentials, query, or fragment.
`--allow-http-loopback` permits HTTP only to numeric loopback addresses for local
tests (for example `http://127.0.0.1:9000`). Public trust roots validate HTTPS;
there is no certificate-verification bypass.

Object URIs use `s3://bucket/` followed by the literal key. Keys are UTF-8 and
encoded once when constructing requests; for example a space is a literal space
in the argument and `%20` denotes three literal key characters. Absolute keys,
empty components, dot components, backslashes, controls, and keys over 1024 bytes
are rejected. Prefixes may be empty or end in `/`. DNS bucket names only.

Downloads first HEAD then GET with the captured ETag in If-Match, require the
exact byte length, and return an anonymous temporary file. CLI `get` publishes
with a temporary sibling and refuses to replace existing local files. PUT hashes
the actual file, signs its digest, streams it, and sends `If-None-Match: *` to
refuse replacement. The S3 server must enforce conditional writes. Failures are
reported without response bodies or credential material. A network failure
during PUT can leave its final commit outcome uncertain; inspect the destination
before retrying. No automatic retries are performed.

`--max-bytes` defaults to 1 GiB and bounds GET/HDFS staging/PUT. Single PUT also
has a 5 GiB ceiling; multipart uploads and recursive copies are unsupported.
LIST returns at most `--max-entries` (default 100000), caps each XML response at
4 MiB, validates keys/prefix, and rejects repeated or missing continuation tokens.
It does not provide an atomic snapshot while a bucket is changing.

`cp` copies one regular file between HDFS and S3 through an anonymous temporary
file. HDFS uses the native `hadoop-client`; `--user` defaults to `hdfs`,
`--replication` to 3. For HDFS mTLS use `--hdfs-tls-dir DIR --hdfs-tls-name NAME`
with native CA/certificate/key material. Without those flags it uses SIMPLE.
HDFS destination creation refuses replacement; a failed native HDFS upload may
remain under construction, following `hadoop-client` semantics. Bucket creation,
deletion, IAM, SSE configuration, virtual-host addressing, retries, and Hadoop
S3A FileSystem interoperability are outside this connector's scope.

Offline local verification:

```
cargo test -p hadoop-s3-connector --offline
cargo clippy -p hadoop-s3-connector --all-targets --offline -- -D warnings
```

Tests include AWS's published IAM ListUsers SigV4 canonical hash/signature and
real loopback HTTP requests for HEAD, conditional GET/PUT, escaped keys, and
ListObjectsV2 continuation tokens. They do not contact AWS or any remote server.
The reference vector is from the [AWS IAM SigV4 request signing example](https://docs.aws.amazon.com/IAM/latest/UserGuide/create-signed-request.html).
Negative HTTP cases reject oversized/truncated downloads, redirects, and LIST
responses whose keys escape the requested prefix.
